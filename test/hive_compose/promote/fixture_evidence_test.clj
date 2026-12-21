(ns hive-compose.promote.fixture-evidence-test
  "The fixture runtime-evidence adapter: versioned identity, sensor
   classification (absent sensor vs dependency failure), scoped readiness,
   scoped refusal, joined trace/log evidence and the verdict. All but the
   last group run against values, no docker, no network."
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.port :as port]
            [hive-compose.promote.fixture-evidence :as fx]
            [hive-compose.stub-trace :as stuck]
            [hive-dsl.result :as r]
            [clojure.string :as str]))

;; SPDX-License-Identifier: MIT

;; The pins and served assets are the real Funeraria evidence verified at
;; .artifacts/fun-core-20261128/plans/combined (office-entry.edn,
;; funeral-agent-denial.edn, build-pins.txt). The loopback endpoint is
;; historical: a plan names the endpoint, but nothing here contacts it.
(def pins
  {"sisf-web" "41d35a1ed1981c1c3324e70bade620c3866cbd7f"
   "sisf-reference" "cd5eb3047030fca32eef5f7d8d1e81f60270161f"
   "domain-schemas" "76637e3898ac11359b222d52249404b2bb8be4f9"
   "design-tokens" "b7d13213ce2a3bf937139adf60760e3ce5590512"
   "autonomous" "0.3.0"})

(def served-assets
  [{:path "/js/compiled/main.js"
    :sha256 "4e73d4e97e13689474afa5ea74fedf9bf9049113a22a1da31aa0f68a12c09b34"
    :bytes 25658998}
   {:path "/js/compiled/mod-reference.js"
    :sha256 "0f663be657946d363ef291101f7924366d1400409e16f0d89d96f321a40589ac"
    :bytes 669750}])

(def plan
  {:fixture/version "1"
   :fixture/id "funeraria/reference-planos"
   :fixture/pins pins
   :fixture/endpoint "https://localhost:18443"
   :fixture/services ["sisf-web" "sisf-reference"]
   :fixture/required-sensors [:browser :trace :postgres]
   :fixture/served-assets served-assets
   :fixture/owner "coordinator:33286"})

(def healthy {"sisf-web" {:state "running" :health :healthy}
              "sisf-reference" {:state "running" :health :none}})

(def ok-sensors {:browser (r/ok {:post 201})
                 :trace (r/ok [{:trace/id "abc"}])
                 :postgres (r/ok {:rows 1})})

;; ---------------------------------------------------------------- plan

(deftest a-plan-is-versioned-and-validated
  (is (= [] (fx/plan-problems plan)))
  (is (fx/valid-plan? plan))
  (testing "an unknown version is a specific problem, not a silent accept"
    (let [problems (fx/plan-problems (assoc plan :fixture/version "2"))]
      (is (seq problems))
      (is (some #(#{[:fixture/version]} (vec (:path %))) problems))))
  (testing "a plan naming no required sensor is invalid: nothing could be measured"
    (is (seq (fx/plan-problems (dissoc plan :fixture/required-sensors)))))
  (testing "and plan-identity refuses it by name, quoting both revisions"
    (let [res (fx/plan-identity (assoc plan :fixture/version "9"))]
      (is (r/err? res))
      (is (= :compose/fixture-plan-invalid (:error res)))
      ;; r/err merges its data at the top level: the pinned revision this
      ;; adapter reads and the revision the plan named are both reported
      (is (= "1" (:expected res)))
      (is (= "9" (:version res)))
      (is (seq (:problems res))))))

(deftest the-fingerprint-is-content-addressed-and-order-free
  (let [f (fx/fingerprint plan)]
    (testing "the same plan fingerprints the same"
      (is (= f (fx/fingerprint plan))))
    (testing "reordering pins or assets does not move it"
      (is (= f (fx/fingerprint (assoc plan :fixture/pins (into (sorted-map) pins)))))
      (is (= f (fx/fingerprint (assoc plan :fixture/served-assets (reverse served-assets))))))
    (testing "a changed pin moves it"
      (is (not= f (fx/fingerprint (assoc-in plan [:fixture/pins "sisf-web"] "deadbeef")))))
    (testing "a changed served asset moves it"
      (is (not= f (fx/fingerprint (assoc plan :fixture/served-assets [(first served-assets)])))))
    (testing "and it is a sha256"
      (is (re-matches #"sha256:[0-9a-f]{64}" f)))))

(deftest identity-carries-the-served-digest-of-the-module-asset
  (let [{:keys [ok]} (fx/plan-identity plan)]
    (is (= "funeraria/reference-planos" (:fixture/id ok)))
    (is (= pins (:fixture/pins ok)))
    (testing "the served digest is the module asset's sha256, the second check beside the pins"
      (is (= "0f663be657946d363ef291101f7924366d1400409e16f0d89d96f321a40589ac"
             (:fixture/served-digest ok))))))

;; ---------------------------------------------------------------- sensors

(deftest an-absent-sensor-is-not-a-failing-dependency
  (testing "nil: never collected is an absence"
    (is (= :unavailable (:sensor/status (fx/classify nil))))
    (is (= :not-collected (:sensor/reason (fx/classify nil)))))
  (testing "an error naming the sensor's absence is still an absence"
    (is (= :unavailable (:sensor/status (fx/classify (r/err :compose/no-trace-query {}))))))
  (testing "a present sensor whose dependency did not answer is a failure"
    (let [row (fx/classify (r/err :trace/unreachable {:url "http://tempo:3200"}))]
      (is (= :dependency-failed (:sensor/status row)))
      (is (= :trace/unreachable (:sensor/reason row)))))
  (testing "a sensor that answered is available and carries no failure"
    (is (= {:sensor/status :available} (fx/classify (r/ok {:rows 1}))))))

(deftest absent-sensors-are-named-from-the-plan
  (is (= [:trace] (fx/absent plan {:browser (r/ok 1) :postgres (r/ok 2)})))
  (is (= [] (fx/absent plan ok-sensors))))

;; ---------------------------------------------------------------- readiness

(deftest readiness-uses-the-stack-run-rule
  (testing "every required service running and healthy-or-no-healthcheck"
    (is (:readiness/ready? (fx/readiness plan healthy))))
  (testing "a service that is not running is not ready, named"
    (let [r (fx/readiness plan (assoc-in healthy ["sisf-reference" :state] "exited"))]
      (is (not (:readiness/ready? r)))
      (is (= ["sisf-reference"] (keys (:readiness/not-ready r))))))
  (testing "an unhealthy service is not ready"
    (is (not (:readiness/ready? (fx/readiness plan (assoc-in healthy ["sisf-web" :health] :starting))))))
  (testing "a service with no container at all is missing"
    (let [r (fx/readiness plan {"sisf-web" {:state "running" :health :healthy}})]
      (is (not (:readiness/ready? r)))
      (is (= "missing" (get-in r [:readiness/not-ready "sisf-reference" :state]))))))

;; ---------------------------------------------------------------- joins

(defn- span [id parent service attrs]
  {:span/id id :span/parent-id parent :span/service service :span/name "op"
   :span/start-ms 1000 :span/duration-ms 5.0 :span/status :unset :span/attrs attrs})

(def trace
  {:trace/id "aaaa0000000000000000000000000001"
   :trace/spans [(span "01" nil "sisf-web" {"hive.run.id" "run1" "test.id" "office-writer"})
                 (span "02" "01" "sisf-reference" {"hive.run.id" "run1" "test.id" "office-writer"})]})

(def foreign-trace
  "The same test id under another run: must never satisfy a join."
  {:trace/id "bbbb0000000000000000000000000002"
   :trace/spans [(span "03" nil "sisf-web" {"hive.run.id" "run-other" "test.id" "office-writer"})]})

(deftest a-trace-join-is-scoped-to-its-run-and-test
  (let [joins (fx/trace-joins [trace foreign-trace] {:run "run1" :test-ids ["office-writer"]})]
    (is (= 1 (count joins)) "the other run's trace is excluded")
    (is (= "run1" (:join/run (first joins))))
    (is (= "office-writer" (:join/test-id (first joins))))
    (is (= 2 (:join/spans (first joins)))))
  (testing "a test id the traces do not carry yields no join"
    (is (= [] (fx/trace-joins [trace] {:run "run1" :test-ids ["nobody"]}))))
  (testing "and no join is inferred from a bare run match"
    (is (= [] (fx/trace-joins [trace] {:run "run1" :test-ids []})))))

(deftest a-log-join-keeps-only-the-window-and-the-test
  (let [logs {"sisf-reference" (str "2026-11-28T18:31:00.000Z hive.run.id=run1 office-writer POST 201\n"
                                    "2026-11-28T18:45:00.000Z hive.run.id=run1 office-writer later, outside\n"
                                    "2026-11-28T18:31:01.000Z hive.run.id=run1 unrelated request")}
        window [1795890660000 1795890662000]   ; 2026-11-28T18:31:00Z .. 18:31:02Z
        joins (fx/log-joins logs {:run "run1" :test-ids ["office-writer"]
                                  :window window :slack-ms 0})]
    (is (= 1 (count joins)))
    (is (= 1 (:join/lines (first joins))) "the line outside the window is dropped")
    (is (every? #(re-find #"18:31:00" %) (:join/excerpt (first joins))))))

;; ---------------------------------------------------- identity: no synthesis

(defn- s [id attrs]
  {:span/id id :span/parent-id nil :span/service "sisf-web" :span/name "op"
   :span/start-ms 1000 :span/duration-ms 5.0 :span/status :unset :span/attrs attrs})

(deftest a-span-tuple-is-read-off-one-span-never-assembled
  (testing "each field comes from the span that carries it"
    (is (= {:run "run1" :test-id "case-a" :operation :op/create :revision 7 :request :req/one}
           (fx/span-correlation (s "01" {"hive.run.id" "run1" "test.id" "case-a"
                                          "hive.operation" "op/create"
                                          "hive.artifact.revision" "7"
                                          "hive.request.id" "req/one"})))))
  (testing "a field the span lacks is nil, not borrowed"
    (is (nil? (:revision (fx/span-correlation (s "01" {"hive.run.id" "run1"})))))))

(deftest mixed-spans-never-synthesize-a-tuple
  ;; Two spans in ONE trace, same run and case, carrying DIFFERENT requests.
  ;; The old implementation took the first value per field across spans, which
  ;; built a tuple no span ever held. Now the disagreement is reported and the
  ;; row is not a witness.
  (let [t {:trace/id "aaaa0000000000000000000000000001"
           :trace/spans [(s "01" {"hive.run.id" "run1" "test.id" "case-a"
                                   "hive.operation" "op/create"
                                   "hive.artifact.revision" "7"
                                   "hive.request.id" "req/one"})
                         (s "02" {"hive.run.id" "run1" "test.id" "case-a"
                                   "hive.operation" "op/create"
                                   "hive.artifact.revision" "7"
                                   "hive.request.id" "req/two"})]}
        [row :as rows] (fx/trace-joins [t] {:run "run1" :test-ids ["case-a"]})]
    (is (= 1 (count rows)))
    (testing "the conflicting field is withheld and named"
      (is (false? (:join/attributed? row)))
      (is (= #{:request} (:join/conflict row)))
      (is (nil? (:join/request row)) "no request is asserted on a disagreement"))
    (testing "but the operation and revision the spans AGREE on survive"
      (is (= :op/create (:join/operation row)))
      (is (= 7 (:join/revision row))))
    (testing "and the overview still reports the errors it saw"
      (is (= 2 (:join/spans row)))
      (is (contains? row :join/errors)))))

(deftest a-span-from-another-run-cannot-supply-a-field
  ;; The run is checked on the SAME span that would supply identity: a trace
  ;; holding one attributed span and one foreign span yields only the
  ;; attributed one, so a foreign span's request can never leak in.
  (let [t {:trace/id "bbbb0000000000000000000000000002"
           :trace/spans [(s "01" {"hive.run.id" "run1" "test.id" "case-a"
                                   "hive.operation" "op/create" "hive.artifact.revision" "7"})
                         (s "02" {"hive.run.id" "run-other" "test.id" "case-a"
                                   "hive.operation" "op/create" "hive.artifact.revision" "7"
                                   "hive.request.id" "req/evil"})]}
        [row :as rows] (fx/trace-joins [t] {:run "run1" :test-ids ["case-a"]})]
    (is (= 1 (count rows)))
    (is (= 1 (:join/spans row)) "only the span attributed to run1 is counted")
    (is (nil? (:join/request row)) "the foreign span's request never appears")
    (is (true? (:join/attributed? row)))))

(deftest a-trace-with-no-observed-identity-is-not-a-witness
  (let [t {:trace/id "cccc0000000000000000000000000003"
           :trace/spans [(s "01" {"hive.run.id" "run1" "test.id" "case-a"})]}
        [row :as rows] (fx/trace-joins [t] {:run "run1" :test-ids ["case-a"]})]
    (is (= 1 (count rows)) "the trace is still listed as an overview")
    (is (false? (:join/attributed? row)))
    (is (nil? (:join/operation row)))
    (is (nil? (:join/revision row)))))

(deftest same-case-interleaved-logs-yield-only-the-owning-run
  (let [logs {"sisf-reference"
              (str "2026-11-28T18:31:00.000Z hive.run.id=run1 office-writer hive.operation=op/create hive.artifact.revision=7 201\n"
                   "2026-11-28T18:31:00.500Z hive.run.id=run-other office-writer hive.operation=op/create hive.artifact.revision=7 201\n"
                   "2026-11-28T18:31:01.000Z hive.run.id=run-other office-writer hive.operation=op/deny hive.artifact.revision=7 403")}
        window [1795890660000 1795890662000]
        [row :as rows] (fx/log-joins logs {:run "run1" :test-ids ["office-writer"]
                                           :window window :slack-ms 0})]
    (is (= 1 (count rows)))
    (testing "the foreign run's same-case lines are excluded"
      (is (= 1 (:join/lines row)))
      (is (every? #(str/includes? % "hive.run.id=run1") (:join/excerpt row))))
    (testing "and the identity is the owning run's"
      (is (= "run1" (:join/run row)))
      (is (= :op/create (:join/operation row)))
      (is (= 7 (:join/revision row)))
      (is (true? (:join/attributed? row))))))

(deftest log-identity-is-never-merged-across-lines
  ;; The anchor line names an operation but NO revision. A later line names a
  ;; revision. The old shape would have merged them; identity is per-line, so
  ;; the row reports what its anchor actually said.
  (let [logs {"svc" (str "2026-11-28T18:31:00.000Z hive.run.id=run1 case-a hive.operation=op/create 201\n"
                         "2026-11-28T18:31:00.100Z hive.run.id=run1 case-a hive.artifact.revision=7 201")}
        window [1795890660000 1795890662000]
        [row :as rows] (fx/log-joins logs {:run "run1" :test-ids ["case-a"]
                                           :window window :slack-ms 0})]
    (is (= 1 (count rows)))
    (is (= :op/create (:join/operation row)))
    (is (nil? (:join/revision row)) "the revision from the other line is not adopted")
    (is (false? (:join/attributed? row)))))

(deftest a-log-set-without-a-run-marker-yields-no-join
  (let [logs {"svc" "2026-11-28T18:31:00.000Z office-writer hive.operation=op/create 201"}
        window [1795890660000 1795890662000]]
    (is (= [] (fx/log-joins logs {:run "run1" :test-ids ["office-writer"]
                                  :window window :slack-ms 0})))
    (testing "a bare case-word hit is not a run marker"
      (is (= [] (fx/log-joins {"svc" "2026-11-28T18:31:00.000Z run1x9 office-writer 201"}
                              {:run "run1" :test-ids ["office-writer"]
                               :window window :slack-ms 0}))))))

;; ---------------------------------------------------------------- readbacks

(deftest a-readback-keeps-its-own-expectation
  (testing "agreeing evidence"
    (let [rb (fx/readback {:id :readback/http :expected {:id 7} :observed {:id 7}
                           :sensor (r/ok {:status 200})})]
      (is (:readback/agree? rb))
      (is (= {:id 7} (:readback/expected rb)))
      (is (= :available (:readback/sensor-status rb)))))
  (testing "a disagreement is recorded, not resolved"
    (let [rb (fx/readback {:id :readback/pg :expected {:id 7} :observed nil
                           :sensor (r/ok {:rows 0})})]
      (is (false? (:readback/agree? rb)))))
  (testing "an unavailable reader leaves the readback unmeasured"
    (let [rb (fx/readback {:id :readback/pg :expected {:id 7} :sensor nil})]
      (is (= :unavailable (:readback/unmeasured rb)))
      (is (not (contains? rb :readback/agree?)))))
  (testing "a failed reader is a dependency failure"
    (let [rb (fx/readback {:id :readback/pg :expected 1 :sensor (r/err :postgres/unreachable {})})]
      (is (= :dependency-failed (:readback/unmeasured rb))))))

(deftest a-readback-carries-the-run-and-test-it-answers-for
  (testing "ids given on the row are kept as given"
    (let [rb (fx/readback {:id :readback/pg :expected 1 :observed 1 :run "run1"
                           :test-id "office-writer" :sensor (r/ok {:rows 1})})]
      (is (= "run1" (:readback/run rb)))
      (is (= "office-writer" (:readback/test-id rb)))))
  (testing "a run-wide default fills a row that names neither"
    (let [[rb] (fx/readbacks [{:id :readback/http :expected 1 :observed 1
                               :sensor (r/ok {:status 200})}] {:run "run1"})]
      (is (= "run1" (:readback/run rb)))
      (is (:readback/agree? rb))))
  (testing "a row's own run wins over the default"
    (let [[rb] (fx/readbacks [{:id :readback/http :expected 1 :observed 1 :run "run9"
                               :sensor (r/ok {:status 200})}] {:run "run1"})]
      (is (= "run9" (:readback/run rb)))))
  (testing "the default is never inferred from the observation"
    (let [[rb] (fx/readbacks [{:id :readback/http :expected {:id 7} :observed {:id 7 :run "guessed"}
                               :sensor (r/ok {:status 200})}] {})]
      (is (nil? (:readback/run rb))))))

;; ---------------------------------------------------------------- refusal

(def active-with-holder
  {"flow-payment" {:project "dc"
                   :services #{"sisf-web" "sisf-reference"}
                   :needs #{}
                   :claims {:coordinator:33286 {:agent "coordinator:33286"}}}})

(deftest a-scope-refusal-names-the-live-holder
  (testing "another live section holds the services: refuse, prepare nothing"
    (let [res (fx/scope-refusal active-with-holder {:self "my-fixture" :project "dc"}
                                ["sisf-web" "sisf-reference"])]
      (is (r/err? res))
      (is (= :compose/fixture-scope-held (:error res)))
      (is (= ["flow-payment"] (mapv :section (:holders res))))
      ;; `ownership/holders` sorts the held services, so membership is the
      ;; contract, not the plan's order
      (is (= #{"sisf-web" "sisf-reference"} (set (:services (first (:holders res))))))))
  (testing "no live holder: ok, nothing refused"
    (is (r/ok? (fx/scope-refusal {} {:self "my-fixture" :project "dc"} ["sisf-web"]))))
  (testing "an orphaned holder with no use does not count as live"
    (let [orphan {"old" {:project "dc" :services #{"sisf-web"} :needs #{} :orphaned-at 1}}]
      (is (r/ok? (fx/scope-refusal orphan {:self "mine" :project "dc"} ["sisf-web"])))))
  (testing "a holder in another compose project is not a conflict"
    (let [other {"elsewhere" {:project "other" :services #{"sisf-web"} :needs #{}}}]
      (is (r/ok? (fx/scope-refusal other {:self "mine" :project "dc"} ["sisf-web"]))))))

;; ---------------------------------------------------------------- verdict

(deftest the-verdict-separates-absence-from-failure
  (testing "ready: every required sensor answered and readiness holds"
    (let [o (fx/observation plan {:health healthy :probes ok-sensors :now 1})]
      (is (= :ready (:fixture/verdict o)))))
  (testing "an absent sensor is :incomplete with it under :unmeasured"
    (let [o (fx/observation plan {:health healthy
                                  :probes (dissoc ok-sensors :trace)
                                  :now 1})]
      (is (= :incomplete (:fixture/verdict o)))
      (is (= [:trace] (:fixture/unmeasured o)))
      (is (= [] (:fixture/failed o)))
      (is (= :unavailable (get-in o [:fixture/sensors :trace :sensor/status])))))
  (testing "a present sensor whose dependency failed is :incomplete with it under :failed"
    (let [o (fx/observation plan {:health healthy
                                  :probes (assoc ok-sensors :trace (r/err :trace/unreachable {}))
                                  :now 1})]
      (is (= :incomplete (:fixture/verdict o)))
      (is (= [] (:fixture/unmeasured o)))
      (is (= [:trace] (:fixture/failed o)))))
  (testing "both at once: each is reported in its own list"
    (let [o (fx/observation plan {:health healthy
                                  :probes {:browser (r/ok 1)
                                           :trace (r/err :trace/unreachable {})}
                                  :now 1})]
      (is (= [:postgres] (:fixture/unmeasured o)))
      (is (= [:trace] (:fixture/failed o)))))
  (testing "sensors all present but a service not ready is :incomplete on readiness"
    (let [o (fx/observation plan {:health (assoc-in healthy ["sisf-web" :state] "exited")
                                  :probes ok-sensors :now 1})]
      (is (= :incomplete (:fixture/verdict o)))
      (is (= [:readiness] (:fixture/failed o)))))
  (testing "a live holder refuses the run before any readiness question"
    (let [o (fx/observation plan {:health healthy :probes ok-sensors
                                  :active active-with-holder :self "mine" :project "dc"
                                  :now 1})]
      (is (= :refused (:fixture/verdict o)))
      (is (= ["flow-payment"] (mapv :section (:fixture/refusals o))))))
  (testing "an invalid plan is :incomplete naming the plan itself"
    (let [o (fx/observation (assoc plan :fixture/version "2")
                            {:health healthy :probes ok-sensors :now 1})]
      (is (= :incomplete (:fixture/verdict o)))
      (is (= [:fixture/plan] (:fixture/failed o)))
      (is (false? (:fixture/plan-valid? o))))))

(deftest the-observation-carries-identity-readiness-and-joins
  (let [o (fx/observation plan {:health healthy :probes ok-sensors
                                :traces [trace foreign-trace]
                                :logs {"sisf-reference" "2026-11-28T18:31:00.000Z hive.run.id=run1 office-writer POST 201"}
                                :run "run1" :test-ids ["office-writer"]
                                :readback-rows [{:id :readback/http :expected {:id 7} :observed {:id 7}
                                                 :sensor (r/ok {:status 200})}]
                                :now 42})]
    (is (= 42 (:fixture/observed-at o)))
    (is (= (fx/fingerprint plan) (get-in o [:fixture/identity :fixture/fingerprint])))
    (is (:readiness/ready? (:fixture/readiness o)))
    ;; joins of mixed source: select the typed trace rows before naming a
    ;; trace id, and keep the log witness asserted on its own terms
    (let [{trace-rows :trace log-rows :log} (group-by :join/source (:fixture/joins o))]
      (is (= ["aaaa0000000000000000000000000001"] (mapv :join/trace-id trace-rows))
          "only the run-scoped trace, never the foreign one")
      (is (every? #(= "run1" (:join/run %)) (concat trace-rows log-rows))
          "every join names the run it is scoped to")
      (is (every? #(= "office-writer" (:join/test-id %)) trace-rows))
      (is (= 1 (count log-rows)) "the log witness is preserved, not dropped with the trace filter")
      (is (= "sisf-reference" (:join/service (first log-rows))))
      (is (= 1 (:join/lines (first log-rows))))
      (is (every? #(= "run1" (:join/run %)) log-rows)))
    (is (:readback/agree? (first (:fixture/readbacks o))))
    (testing "the whole observation prints as EDN and reads back"
      (let [s (pr-str o)]
        (is (= o (edn/read-string s)))))))

;; ---------------------------------------------------------------- stub integration

(deftest a-stub-trace-store-drives-the-join-without-a-network
  (let [tq (stuck/query [trace foreign-trace])
        res (port/-find-traces tq {:attrs {"hive.run.id" "run1" "test.id" "office-writer"}
                                                :limit 10})]
    (is (r/ok? res))
    (is (= ["aaaa0000000000000000000000000001"] (mapv :trace/id (:ok res))))
    (testing "the adapter classifies an unreachable store as a dependency failure"
      (stuck/fail! tq :find-traces)
      (let [failed (port/-find-traces tq {:attrs {} :limit 1})]
        (is (= :dependency-failed (:sensor/status (fx/classify failed)))))
      (testing "and an unasked store as an absence"
        (is (= :unavailable (:sensor/status (fx/classify nil))))))))
