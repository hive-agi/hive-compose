(ns hive-compose.promote.fixture-evidence-boundary-test
  "The cross-package acceptance gate: a REAL hive-compose fixture observation,
   translated by the producer's own boundary, consumed by the REAL
   `hive-test.evidence/read-run` and judged by `hive-test.evidence/diagnose`.

   Nothing here hand-writes a normalized evidence row. Every observation comes
   from `fx/observation` over actual trace and log values, exactly as the
   pipeline produces them. The one translation is `fx/->evidence-run`, the
   producer's documented integration seam, and it is given an EXPLICIT
   case->check map: a join names a case, the receiver matches on a check id,
   and nothing infers one from the other.

   The negatives are the point. A ready in-run observation must pass with no
   hand-written substitute, and a same-case foreign run, a wrong operation, a
   stale revision, a contradictory tuple or an unattributed trace must NOT
   satisfy a check."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.promote.fixture-evidence :as fx]
            [hive-dsl.result :as r]
            ;; the REAL receiver, supplied per-invocation on :paths
            [hive-test.evidence :as ev]))

;; SPDX-License-Identifier: MIT

(def run "run1")

(def plan
  {:fixture/version "1"
   :fixture/id "funeraria/reference-planos"
   :fixture/pins {"sisf-web" "41d35a1ed1981c1c3324e70bade620c3866cbd7f"}
   :fixture/endpoint "https://localhost:18443"
   :fixture/services ["sisf-web"]
   :fixture/required-sensors [:browser :trace]
   :fixture/owner "coordinator:33286"})

(def healthy {"sisf-web" {:state "running" :health :healthy}})
(def ok-sensors {:browser (r/ok {:post 201}) :trace (r/ok [])})

(def window [1795890660000 1795890662000])

;; ── the real producer input ────────────────────────────────────────────────

(defn- span [id attrs]
  {:span/id id :span/parent-id nil :span/service "sisf-web" :span/name "op"
   :span/start-ms 1000 :span/duration-ms 5.0 :span/status :unset :span/attrs attrs})

(defn- trace-of [id attrs] {:trace/id id :trace/spans [(span "01" attrs)]})

(def ready-trace
  (trace-of "aaaa0000000000000000000000000001"
            {"hive.run.id" run "test.id" "case-a"
             "hive.operation" "op/create" "hive.artifact.revision" "7"}))

(def ready-logs
  {"sisf-web" "2026-11-28T18:31:00.000Z hive.run.id=run1 case-a hive.operation=op/create hive.artifact.revision=7 201"})

(defn- observe
  "A REAL observation: the producer folds traces, logs and sensors itself.
   `op`, when given, is the operation the caller asks the trace join to PROVE;
   nil means no operation filter, so a trace is selected on run and case alone
   and reported as an overview when it carries no identity."
  ([traces logs] (observe traces logs :op/create))
  ([traces logs op]
   (fx/observation (cond-> plan op (assoc :fixture/required-sensors [:browser :trace]))
                   (cond-> {:health healthy :probes ok-sensors
                            :traces traces :logs logs
                            :run run :test-ids ["case-a"]
                            :now 1}
                     op (assoc :operation op)))))

;; ── the expected checks, held INDEPENDENT of the observation ───────────────

(def check-render
  {:check/id :c/rendered
   :check/case :case/a
   :check/operation :op/create
   :check/revision 7
   :check/layer :render
   :check/want :present})

(def case->check {"case-a" :c/rendered})

(defn- translate [observation]
  (fx/->evidence-run observation run {:case->check case->check}))

(defn- diagnose! [observation]
  (ev/diagnose run [check-render] (translate observation)))

;; ── the positive ──────────────────────────────────────────────────────────

(deftest a-ready-in-run-observation-passes-with-no-hand-written-substitute
  (let [o (observe [ready-trace] ready-logs)
        r (diagnose! o)]
    (testing "the producer attributed the trace from real span metadata"
      (is (true? (:join/attributed? (first (:fixture/joins o)))))
      (is (= :op/create (:join/operation (first (:fixture/joins o)))))
      (is (= 7 (:join/revision (first (:fixture/joins o))))))
    (testing "and the real receiver, reading that, passes the check"
      (is (= :passed (:report/status r)) (pr-str r))
      (is (true? (:report/pass? r)))
      (is (empty? (:report/rejected r))))
    (testing "the witness is harness provenance, not a browser request"
      (is (= :harness (get-in r [:report/checks 0 :witness :source]))))))

;; ── the negatives ─────────────────────────────────────────────────────────

(deftest a-same-case-foreign-run-log-does-not-satisfy-the-check
  (let [foreign {"sisf-web" "2026-11-28T18:31:00.000Z hive.run.id=run-other case-a hive.operation=op/create hive.artifact.revision=7 201"}
        o (observe [ready-trace] foreign)
        r (diagnose! o)]
    (testing "the foreign run's log line yielded no log join at all"
      (is (empty? (filter #(= :log (:join/source %)) (:fixture/joins o)))))
    (testing "and the trace join, which is ours, is the only evidence"
      (is (= 1 (count (:evidence (translate o))))))))

(deftest log-checks-bind-to-exact-run-case-and-field-tokens
  (let [base "hive.operation=op/create hive.artifact.revision=7"
        rows [["legacy case token" :passed (str "hive.run.id=run1 case-a " base)]
              ["explicit case field" :passed (str "test.id=case-a run.id=run1 " base)]
              ["prefixed bare case" :incomplete (str "hive.run.id=run1 case-a-shadow " base)]
              ["prefixed explicit case" :incomplete (str "test.id=case-a-shadow hive.run.id=run1 " base)]
              ["unrelated field" :incomplete (str "hive.run.id=run1 label=case-a " base)]
              ["explicit neighboring case with a mention" :incomplete
               (str "hive.run.id=run1 test.id=other mentioned case-a " base)]
              ["case and run mentioned only inside a quoted message" :incomplete
               (str "msg=\"mentioned hive.run.id=run1 test.id=case-a " base " \"")]
              ["duplicate conflicting case markers" :incomplete
               (str "hive.run.id=run1 test.id=case-a test.id=other " base)]
              ["duplicate conflicting run markers" :incomplete
               (str "run=other hive.run.id=run1 test.id=case-a " base)]
              ["a different key containing the expected key" :incomplete
               "hive.run.id=run1 case-a old.hive.operation=op/create hive.artifact.revision=7"]
              ["duplicate conflicting operation fields" :incomplete
               (str "hive.run.id=run1 case-a " base " hive.operation=op/other")]
              ["unterminated quoted message" :incomplete
               (str "msg=\"mentioned hive.run.id=run1 test.id=case-a " base)]
              ["adjacent case token at the end" :passed
               (str "hive.run.id=run1,case-a, " base)]]]
    (doseq [[label expected line] rows]
      (testing label
        (let [o (observe [] {"sisf-web" (str "2026-11-28T18:31:00.000Z " line)})
              translated (translate o)]
          (is (= expected (:report/status (diagnose! o))))
          (is (= (if (= :passed expected) 1 0) (count (:evidence translated)))))))))

(deftest log-case-can-be-an-exact-quoted-identifier
  (let [id "checkout \"pays\""
        scope {:run run :test-ids [id]}
        [row] (fx/log-joins {"svc" (str "run=run1 test.id=\"checkout \\\"pays\\\"\" "
                                        "hive.operation=op/create hive.artifact.revision=7")}
                            scope)]
    (is (= id (:join/test-id row)))
    (is (true? (:join/attributed? row)))
    (is (= [] (fx/log-joins {"svc" (str "run=run1 test.id=\"checkout \\\"pays\\\" eventually\" "
                                        "hive.operation=op/create hive.artifact.revision=7")}
                            scope)))))

(deftest trace-and-log-keep-the-observed-request-token
  (doseq [[token normalized] [["0042" 42]
                              ["req/observed" :req/observed]
                              [":req/observed" :req/observed]]]
    (let [attrs {"hive.run.id" run "test.id" "case-a"
                 "hive.operation" "op/create" "hive.artifact.revision" "7"
                 "hive.request.id" token}
          logs {"sisf-web" (str "run=" run " test.id=case-a hive.operation=op/create"
                                " hive.artifact.revision=7 hive.request.id=" token)}
          o (observe [(trace-of "token-trace" attrs)] logs)
          joins (:fixture/joins o)]
      (is (= [:trace :log] (mapv :join/source joins)))
      (is (= [token token] (mapv :join/request-token joins)))
      (is (= [normalized normalized] (mapv :join/request joins)))
      (is (= [normalized normalized] (mapv :evidence/request (:evidence (translate o))))))))

(deftest a-wrong-operation-trace-does-not-satisfy-the-check
  (let [wrong (trace-of "dddd0000000000000000000000000004"
                        {"hive.run.id" run "test.id" "case-a"
                         "hive.operation" "op/deny" "hive.artifact.revision" "7"})
        o (observe [wrong] {})
        r (diagnose! o)]
    (testing "operation selection excluded it: no join was produced"
      (is (empty? (:fixture/joins o))))
    (testing "so the check is incomplete, not passed"
      (is (= :incomplete (:report/status r)) (pr-str r)))))

(deftest a-stale-revision-does-not-satisfy-the-check
  (let [stale (trace-of "eeee0000000000000000000000000005"
                        {"hive.run.id" run "test.id" "case-a"
                         "hive.operation" "op/create" "hive.artifact.revision" "6"})
        o (observe [stale] {})
        r (diagnose! o)]
    (testing "the producer reported the revision it actually observed"
      (is (= 6 (:join/revision (first (:fixture/joins o))))))
    (testing "and the receiver refused it as stale rather than passing it"
      (is (= :incomplete (:report/status r)) (pr-str r))
      (is (= [:stale-revision] (map :reason (:report/rejected r)))))))

(deftest contradictory-spans-are-withheld-not-invented
  ;; Two spans carry DIFFERENT requests. The producer must not pick one; the
  ;; row is unattributed and therefore cannot witness.
  (let [t {:trace/id "9999000000000000000000000000007"
           :trace/spans [(span "01" {"hive.run.id" run "test.id" "case-a"
                                     "hive.operation" "op/create"
                                     "hive.artifact.revision" "7"
                                     "hive.request.id" "req/one"})
                         (span "02" {"hive.run.id" run "test.id" "case-a"
                                     "hive.operation" "op/create"
                                     "hive.artifact.revision" "7"
                                     "hive.request.id" "req/two"})]}
        o (observe [t] {})
        translated (translate o)
        r (diagnose! o)]
    (is (= #{:request} (:join/conflict (first (:fixture/joins o)))))
    (is (false? (:join/attributed? (first (:fixture/joins o)))))
    (is (= 1 (count (:unattributed translated))) "kept for the overview")
    (is (empty? (:evidence translated)) "but not translated into a witness")
    (is (= :incomplete (:report/status r)) (pr-str r))))

(deftest complementary-spans-cannot-supply-a-request-witness
  (let [shared {"hive.run.id" run "test.id" "case-a" "hive.operation" "op/create"}
        t {:trace/id "split"
           :trace/spans [(span "01" (assoc shared "hive.artifact.revision" "7"))
                         (span "02" (assoc shared "hive.request.id" "req/one"))]}
        observation (observe [t] {})
        row (first (:fixture/joins observation))
        translated (translate observation)
        report (ev/diagnose run [(assoc check-render :check/request :req/one)] translated)]
    (is (= 2 (:join/spans row)))
    (is (false? (:join/attributed? row)))
    (is (= [row] (:unattributed translated)))
    (is (empty? (:evidence translated)))
    (is (= :incomplete (:report/status report)))))

(deftest an-error-on-a-partial-span-cannot-fail-the-attributed-check
  (let [attrs {"hive.run.id" run "test.id" "case-a" "hive.operation" "op/create"
               "hive.artifact.revision" "7" "hive.request.id" "req/one"}
        partial (-> attrs
                    (dissoc "hive.request.id")
                    (->> (span "02"))
                    (assoc :span/status :error))
        observation (observe [{:trace/id "partial-error"
                               :trace/spans [(span "01" attrs) partial]}] {})
        row (first (:fixture/joins observation))]
    (is (true? (:join/attributed? row)))
    (is (= 1 (:join/errors row)))
    (is (= :passed (:report/status (diagnose! observation))))))

(deftest an-unattributed-trace-is-an-overview-not-a-witness
  ;; A trace with no observed operation. Observed WITHOUT an operation filter,
  ;; so it is selected on run and case and surfaces as an overview row -- it is
  ;; not silently discarded, and it does not witness.
  (let [bare (trace-of "ffff0000000000000000000000000006"
                       {"hive.run.id" run "test.id" "case-a"})
        o (observe [bare] {} nil)
        translated (translate o)
        r (diagnose! o)]
    (testing "it is listed as an overview, not lost"
      (is (= 1 (count (:fixture/joins o))))
      (is (false? (:join/attributed? (first (:fixture/joins o)))))
      (is (= 1 (count (:unattributed translated)))))
    (testing "but it contributes no evidence and witnesses nothing"
      (is (empty? (:evidence translated)))
      (is (= :incomplete (:report/status r)) (pr-str r))
      (is (= :no-witness (get-in r [:report/causes :c/rendered]))))))

;; ── the boundary itself ───────────────────────────────────────────────────

(deftest the-boundary-carries-every-identity-key-the-receiver-compares
  (let [o (observe [ready-trace] ready-logs)
        translated (translate o)
        obs (first (:evidence translated))]
    (testing "run, check, operation and revision all survive the seam"
      (is (= run (:evidence/run obs)))
      (is (= :c/rendered (:evidence/check-id obs)) "the configured CHECK id, not the case")
      (is (= :op/create (:evidence/operation obs)))
      (is (= 7 (:evidence/revision obs)))
      (is (string? (:evidence/id obs)) "an id, so the receiver can report it")))
  (testing "read-run folds the translated sensors without renaming them"
    (let [norm (ev/read-run (translate (observe [ready-trace] ready-logs)))]
      (is (some #(= :ready (:sensor/status %)) (:sensors norm))))))

(deftest an-unmapped-join-is-an-overview-record-never-evidence
  (let [o (observe [ready-trace] ready-logs)]
    (testing "with no configuration NOTHING is emitted as evidence"
      (let [t (fx/->evidence-run o run)]
        (is (empty? (:evidence t)))
        (is (= 2 (count (:unmapped t)))
            "BOTH the trace join and the log join survive as overview records")
        (is (= #{"case-a"} (set (map :join/test-id (:unmapped t)))))
        (is (= #{:trace :log} (set (map :join/source (:unmapped t)))))))
    (testing "and no record anywhere carries a :evidence/check-id"
      (let [t (fx/->evidence-run o run)]
        (is (not-any? #(contains? % :evidence/check-id) (:evidence t)))))
    (testing "a map that does not cover the case leaves it unmapped too"
      (let [t (fx/->evidence-run o run {:case->check {"other" :c/x}})]
        (is (empty? (:evidence t)))
        (is (= 2 (count (:unmapped t))))))))

(deftest a-case-id-equal-to-a-check-id-is-not-accepted-by-accident
  ;; The whole point of the rule. Here the case id IS a plausible check id and
  ;; it IS the check the plan expects. With no explicit binding the old
  ;; fallback `(get m k k)` would have emitted it and the check would pass by
  ;; collision. It must not.
  (let [o (fx/observation plan {:health healthy :probes ok-sensors
                                :traces [ready-trace] :logs {}
                                :run run :test-ids ["case-a"]
                                :operation :op/create :now 1})
        colliding-check {:check/id "case-a"
                         :check/case :case/a
                         :check/operation :op/create
                         :check/revision 7
                         :check/layer :render
                         :check/want :present}
        no-binding (fx/->evidence-run o run)
        r-unbound (ev/diagnose run [colliding-check] no-binding)
        r-bound   (ev/diagnose run [colliding-check]
                               (fx/->evidence-run o run {:case->check {"case-a" "case-a"}}))]
    (testing "unbound, the colliding id is not emitted as evidence"
      (is (empty? (:evidence no-binding)))
      (is (= 1 (count (:unmapped no-binding)))))
    (testing "so the check is NOT satisfied by the id collision"
      (is (= :incomplete (:report/status r-unbound)) (pr-str r-unbound))
      (is (not (:report/pass? r-unbound)))
      (is (= ["case-a"] (vec (:report/incomplete r-unbound)))))
    (testing "but an EXPLICIT binding of that same pair does pass"
      (is (= :passed (:report/status r-bound)) (pr-str r-bound)))))

(deftest readbacks-need-no-mapping-and-are-passed-through
  (let [o (fx/observation plan {:health healthy :probes ok-sensors
                                :traces [] :logs {}
                                :run run :test-ids ["case-a"]
                                :readback-rows [{:id :c/rendered
                                                 :expected {:id 7} :observed {:id 7}
                                                 :observed-identity {:operation :op/create
                                                                     :revision 7}
                                                 :sensor (r/ok {:status 200})}]
                                :now 1})
        t (fx/->evidence-run o run)]      ; no :case->check at all
    (testing "a readback carries its own actual :readback/id, so it needs none"
      (is (= 1 (count (:evidence t))))
      (is (= :c/rendered (:evidence/check-id (first (:evidence t))))))
    (testing "and it keeps its observer-read identity"
      (let [x (first (:evidence t))]
        (is (= :op/create (:evidence/operation x)))
        (is (= 7 (:evidence/revision x)))))
    (testing "while no join was emitted for the same run"
      (is (empty? (:unmapped t))))))
