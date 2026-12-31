(ns hive-compose.addon-test
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [hive-addon.protocol :as addon]
            [hive-compose.addon :as sut]
            [hive-compose.stub :as stub]
            [hive-compose.stub-runner :as stub-runner]))

;; SPDX-License-Identifier: MIT

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "hive-compose-test"
                                                (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- config [dir engine]
  {:compose/profiles [{:profile/id "api" :profile/dir "/w/shop"}
                      {:profile/id "blog" :profile/dir "/w/blog"}]
   :compose/profiles-file (str dir "/absent.edn")
   :compose/state-file (str dir "/state.edn")
   :compose/engine engine
   :compose/initial-delay-ms 3600000})

(defn- call [a params]
  (let [{:keys [content isError]} ((:handler (first (addon/tools a))) params)]
    {:error? (boolean isError)
     :body (json/read-str (:text (first content)) :key-fn keyword)}))

(deftest construction-is-pure
  (let [a (sut/addon-ctor {})]
    (is (= "hive.compose" (addon/addon-id a)))
    (is (= :new (:lifecycle @(:state a))))
    (is (nil? (:scheduler @(:state a))))))

(deftest test-params-are-exactly-what-test-reads
  (testing "PR #60 review M2: command-params \"test\" (what the API and Req_test accept) equals what test-opts reads"
    (is (= sut/test-params (get sut/command-params "test")))
    ;; every declared param, each with a value: a param test-opts reads shows
    ;; up in the opts, one it ignores does not
    (let [props (keys (get-in (sut/tool nil) [:inputSchema :properties]))
          read-by (fn [p] (seq (#'sut/test-opts {p (if (#{"keep_up" "dry_run" "wait" "skip_fails"} p) true "x")})))]
      (is (= sut/test-params (set (filter read-by props))))))
  (is (contains? (get sut/command-params "test") "wait") "wait=false is no longer refused"))

(deftest lifecycle-is-idempotent-and-stops-the-reaper
  (let [dir (temp-dir)
        a (sut/make-addon (config dir (stub/engine {})))]
    (is (:success? (addon/initialize! a {})))
    (is (:already-initialized? (addon/initialize! a {})))
    (let [sched (:scheduler @(:state a))]
      (is (= :ok (:status (addon/health a))))
      (addon/shutdown! a)
      (addon/shutdown! a)
      (is (.isShutdown ^java.util.concurrent.ExecutorService sched))
      (is (= :down (:status (addon/health a)))))))

(deftest the-state-root-has-one-key-and-runs-never-double-nest
  ;; friction 20261128023022-1403224c: :compose/runs-dir "/x/runs" put cells
  ;; under /x/runs/runs/<run>/...
  (let [state-dir-of (fn [extra]
                       (let [dir (temp-dir)
                             a (sut/make-addon (merge (config dir (stub/engine {})) {:compose/swarm? false} extra))]
                         (addon/initialize! a {})
                         (try (:state-dir (:ctx @(:state a)))
                              (finally (addon/shutdown! a)))))]
    (is (= "/tmp/lo01" (state-dir-of {:compose/state-dir "/tmp/lo01"})))
    (is (= "/tmp/lo01" (state-dir-of {:compose/runs-dir "/tmp/lo01/runs"}))
        "the legacy key naming the runs dir itself is read as its parent")
    (is (= "/tmp/lo01" (state-dir-of {:compose/runs-dir "/tmp/lo01/runs/"})))
    (is (= "/tmp/lo01" (state-dir-of {:compose/runs-dir "/tmp/lo01"})) "the legacy key as the state root")
    (is (= "/tmp/a" (state-dir-of {:compose/state-dir "/tmp/a" :compose/runs-dir "/tmp/b"}))
        ":compose/state-dir wins")
    (is (= "/tmp/lo01/runs/x/payment/fun-payment/reports"
           (str (hive-compose.boundary.runs/runs-dir (state-dir-of {:compose/runs-dir "/tmp/lo01/runs"}))
                "/x/payment/fun-payment/reports")))))

(deftest adopt-dry-run-through-the-tool-changes-no-state
  ;; friction 20261129003439-7de7b951
  (let [dir (temp-dir)
        engine (stub/engine {"blog" ["ghost" "mysql"]})
        a (sut/make-addon (assoc (config dir engine) :compose/swarm? false :compose/adopt? false))]
    (addon/initialize! a {})
    (try
      (stub/run-outside! engine "blog" #{"ghost"})
      (let [{:keys [error? body]} (call a {"command" "adopt" "dry_run" true})]
        (is (not error?) (pr-str body))
        (is (true? (:dry-run body)))
        (is (= [] (:adopted body)) "nothing was adopted")
        (is (= ["blog"] (mapv :id (:would-adopt body))))
        (is (= ["ghost" "mysql"] (:services (first (:would-adopt body))))))
      (is (= [] (get-in (call a {"command" "who"}) [:body :sections])) "no section was created")
      (is (not (.exists (io/file dir "state.edn"))) "the state file was not written")
      (is (= ["blog"] (:adopted (:body (call a {"command" "adopt"})))) "a real adopt still adopts")
      (finally (addon/shutdown! a)))))

(deftest claim-through-the-tool-renews-by-preset-id-and-takes-a-wave-ttl
  (let [dir (temp-dir)
        engine (stub/engine {"api" ["api" "db"]})
        a (sut/make-addon (assoc (config dir engine) :compose/swarm? false))
        ups #(count (filter (comp #{:up :restart :recreate} first) (stub/calls engine)))]
    (addon/initialize! a {})
    (try
      (let [first-claim (call a {"command" "claim" "profile" "api" "agent" "ling-1"})]
        (is (not (:error? first-claim)) (pr-str first-claim))
        (is (contains? (:body first-claim) :started)))
      (let [n (ups)]
        (doseq [params [{"command" "claim" "profile" "api" "agent" "ling-2"}
                        {"command" "claim" "target" "api" "agent" "ling-3"}
                        {"command" "claim" "target" "api" "agent" "coordinator:f07f8867"
                         "note" "pv01 gate" "ttl_minutes" 240}]]
          (let [res (call a params)]
            (is (not (:error? res)) (pr-str params res))
            (is (:renewed (:body res)) (pr-str params))
            (is (not (contains? (:body res) :started)))))
        (is (= n (ups)) "a renewal, by profile= or target=, never calls up"))
      (let [w (get-in (call a {"command" "who"}) [:body :sections 0 :claims :coordinator:f07f8867])]
        (is (true? (:wave? w)))
        (is (= "pv01 gate" (:note w))))
      (testing "over the bound: refused, naming it"
        (let [res (call a {"command" "claim" "target" "api" "agent" "coordinator:f07f8867"
                           "note" "x" "ttl_minutes" 481})]
          (is (:error? res))
          (is (= "claim-ttl-over-max" (get-in res [:body :error])))
          (is (= 480 (get-in res [:body :max])))))
      (testing "release by target= id"
        (let [res (call a {"command" "release" "target" "api" "agent" "ling-3"})]
          (is (not (:error? res)) (pr-str res))))
      (finally (addon/shutdown! a)))))

(deftest stack-commands-drive-runs-and-persist-them
  (let [dir (temp-dir)
        engine (stub/engine {} {} {"kafka" {"kafka" {}} "shop" {"api" {}}})
        cfg (assoc (config dir engine)
                   :compose/projects {"kafka" {:project/id "kafka" :project/dir "/w/kafka"
                                               :project/provides {"kafka" {:service "kafka"}}}
                                      "shop" {:project/id "shop" :project/dir "/w/shop"
                                              :project/needs {"kafka" {}}}}
                   :compose/stacks {"shop" {:stack/id "shop" :stack/consumers ["shop"]}})
        a (sut/make-addon cfg)]
    (addon/initialize! a {})
    (try
      (let [up (call a {"command" "stack-up" "stack" "shop" "run" "shoprun1"})]
        (is (not (:error? up)) (pr-str up))
        (is (= "shoprun1" (:run (:body up)))))
      (is (contains? (:stacks (edn/read-string (slurp (io/file dir "state.edn")))) "shoprun1")
          "persisted beside :active")
      (is (= ["shoprun1"] (map :run (:stacks (:body (call a {"command" "stack-status"}))))))
      (is (string? (:text (:body (call a {"command" "plan" "stack" "shop"})))))
      (is (not (:error? (call a {"command" "claim" "target" "stack:shoprun1" "agent" "ling-1"}))))
      (testing "a restart keeps the run"
        (addon/shutdown! a)
        (addon/initialize! a {})
        (is (= ["shoprun1"] (map :run (:stacks (:body (call a {"command" "stack-status"})))))))
      (is (not (:error? (call a {"command" "release" "target" "stack:shoprun1" "agent" "ling-1"}))))
      (let [down (call a {"command" "stack-down" "run" "shoprun1"})]
        (is (not (:error? down)) (pr-str down)))
      (is (= #{} (stub/running engine "kafka")))
      (is (empty? (:stacks (edn/read-string (slurp (io/file dir "state.edn"))))))
      (is (:error? (call a {"command" "stack-up" "stack" "nope"})))
      (finally (addon/shutdown! a)))))

(deftest projects-and-plan-name-a-configured-project-that-is-gone
  (let [dir (temp-dir)
        engine (stub/engine {} {} {"shop" {"api" {}}})
        cfg (assoc (config dir engine)
                   :compose/projects {"gone" {:project/id "gone" :project/dir "/w/gone"}
                                      "shop" {:project/id "shop" :project/dir "/w/shop"}}
                   :compose/stacks {"s" {:stack/id "s" :stack/consumers ["gone" "shop"]}}
                   ;; the injected existence port: /w/gone is not there
                   :compose/exists? #{"/w/shop" "/w/shop/compose.yaml"})
        a (sut/make-addon cfg)]
    (addon/initialize! a {})
    (try
      (let [res (call a {"command" "projects"})
            gone (first (filter #(= "gone" (:name %)) (:body res)))]
        (is (not (:error? res)) (pr-str res))
        (is (= "missing" (:status gone)))
        ;; JSON writes a keyword by its name, as the error envelopes do
        (is (= {:reason "project-missing" :project "gone" :missing "dir" :paths ["/w/gone"]}
               (get-in gone [:configured 0 :problem]))))
      (let [plan (:body (call a {"command" "plan" "stack" "s"}))]
        (is (= ["gone"] (map :project (:problems plan))) (pr-str plan)))
      (finally (addon/shutdown! a)))))

(deftest a-throwing-exists-port-never-breaks-projects-or-plan
  (let [dir (temp-dir)
        engine (stub/engine {} {} {"shop" {"api" {}}})
        a (sut/make-addon (assoc (config dir engine)
                                 :compose/projects {"shop" {:project/id "shop" :project/dir "/w/shop"}}
                                 :compose/stacks {"s" {:stack/id "s" :stack/consumers ["shop"]}}
                                 :compose/exists? (fn [_] (throw (SecurityException. "denied")))))]
    (addon/initialize! a {})
    (try
      (let [res (call a {"command" "projects"})]
        (is (not (:error? res)) (pr-str res))
        (is (= #{"project-unreadable"} (set (keep #(get-in % [:configured 0 :problem :reason]) (:body res))))))
      (let [plan (call a {"command" "plan" "stack" "s"})]
        (is (= ["project-unreadable"] (map :reason (:problems (:body plan)))) (pr-str plan)))
      (finally (addon/shutdown! a)))))

(deftest test-command-runs-the-suite-matrix
  (let [dir (temp-dir)
        engine (stub/engine {} {} {"pg" {"db" {}} "shop" {"api" {}}})
        runner (stub-runner/suite-runner {"smoke/shop" {:exit 1 :passed 1 :failed 1}})
        cfg (assoc (config dir engine)
                   :compose/suite-runner runner
                   :compose/projects {"pg" {:project/id "pg" :project/dir "/w/pg"
                                            :project/provides {"postgres" {:service "db"}}}
                                      "shop" {:project/id "shop" :project/dir "/w/shop"
                                              :project/needs {"postgres" {}}}}
                   :compose/suites [{:suite/id "smoke" :suite/command "make e2e" :suite/projects ["shop"]}])
        a (sut/make-addon cfg)]
    (addon/initialize! a {})
    (try
      (is (contains? (:commands (:body (call a {"command" "help"}))) :test))
      (let [dry (call a {"command" "test" "suites" "smoke" "projects" "shop" "run" "dry001" "dry_run" true})]
        (is (not (:error? dry)) (pr-str dry))
        (is (= ["make e2e"] (map :command (:runners (:body dry)))))
        (is (empty? (stub-runner/suite-runs runner)) "dry_run starts nothing"))
      (let [res (call a {"command" "test" "suites" "smoke" "run" "ci001" "sha" "1a2b3c"})]
        (is (not (:error? res)) (pr-str res))
        (is (= ["failed" 1 true] ((juxt :status :exit :stack-kept?) (:body res))))
        (is (= "1a2b3c" (:sha (:since (first (:cases (:body (call a {"command" "flaky"})))))))
            "the flake history names the commit a case has failed since")
        (is (contains? (:stacks (edn/read-string (slurp (io/file dir "state.edn")))) "ci001")
            "a failed matrix stays up, recorded"))
      (finally (addon/shutdown! a)))))

(deftest tool-drives-profiles-and-persists-state
  (let [dir (temp-dir)
        engine (stub/engine {"api" ["api" "db"] "blog" ["ghost"]})
        a (sut/make-addon (config dir engine))]
    (addon/initialize! a {})
    (try
      (is (= ["api" "db"] (:services (:body (call a {"command" "up" "profile" "api"})))))
      (is (= "blog" (:profile (:body (call a {:command "switch" :profile "blog"})))))
      (is (= #{} (stub/running engine "shop")))
      (is (= "blog" (:current (edn/read-string (slurp (io/file dir "state.edn"))))))
      (testing "errors are flagged"
        (is (:error? (call a {"command" "up" "profile" "nope"})))
        (is (:error? (call a {"command" "up"})))
        (is (:error? (call a {"command" "bogus"}))))
      (testing "a restart picks the active map back up"
        (addon/shutdown! a)
        (let [b (sut/make-addon (config dir engine))]
          (addon/initialize! b {})
          (is (= ["blog"] (keys (:active @(:state (:ctx @(:state b)))))))
          (addon/shutdown! b)))
      (finally (addon/shutdown! a)))))

(deftest invalid-config-fails-initialize
  (let [a (sut/make-addon {:compose/profiles [{:profile/id "x"}]
                           :compose/profiles-file "/nonexistent/x.edn"})]
    (is (false? (:success? (addon/initialize! a {}))))
    (is (:error? (call a {"command" "status"})))))

(deftest first-tick-adopts-then-reaps
  (let [dir (temp-dir)
        engine (stub/engine {"blog" ["ghost"]} {"blog" #{"ghost"}})
        a (sut/make-addon (config dir engine))]
    (addon/initialize! a {})
    (try
      (is (= ["blog"] (:adopted (sut/tick! a))))
      (is (nil? (:adopted (sut/tick! a))) "adoption runs once")
      (finally (addon/shutdown! a)))))

(deftest flaky-ranks-runs-recorded-through-the-hook
  (let [dir (temp-dir)
        a (sut/make-addon (config dir (stub/engine {})))
        record! (:compose/record-run! (addon/hooks a))]
    (is (= :compose/not-initialized (:error (record! {:run/id "run-0" :suite/id "api"}))))
    (addon/initialize! a {})
    (try
      (doseq [[i s] (map-indexed vector [:passed :failed :passed :failed])]
        (is (= 2 (:appended (:ok (record! {:run/id (str "run" i) :suite/id "api" :project "shop"
                                           :exit 0
                                           :report {:report/cases [{:case/id "api/T.flap" :case/status s}]}}))))))
      (is (.exists (io/file dir "flake-history.ednl")) "the history lives beside the state file")
      (let [{:keys [error? body]} (call a {"command" "flaky" "suite" "api" "limit" 5})]
        (is (not error?))
        (is (= ["api/T.flap" "api/(run)"] (mapv :case (:cases body))))
        (is (= "flaky" (:class (first (:cases body))))))
      (is (= 1 (count (:cases (:body (call a {"command" "flaky" "suite" "api" "limit" 0})))))
          "a limit below 1 still answers one case")
      (is (= 0 (:total (:body (call a {"command" "flaky" "project" "blog"})))))
      (finally (addon/shutdown! a)))))

(deftest reload-reads-the-config-declared-now
  (testing "an addon block edited after init (config A -> B) is what reload! runs on"
    (let [dir (temp-dir)
          declared (io/file dir "addon-config.edn")
          block-a {:compose/profiles [{:profile/id "api" :profile/dir "/w/shop"}]}
          block-b {:compose/profiles [{:profile/id "escala-dev" :profile/dir "/w/escala"}]}
          _ (spit declared (pr-str block-a))
          a (sut/make-addon (assoc (config dir (stub/engine {}))
                                   :compose/profiles nil
                                   :compose/config-source #(edn/read-string (slurp declared))))]
      ;; the host hands initialize! the block declared at that time merged in
      (is (:success? (addon/initialize! a block-a)))
      (try
        (let [same (:body (call a {"command" "reload"}))]
          (is (= ["api"] (:profiles same)))
          (is (= {} (:changed same)))
          (is (string? (:note same)) "an unchanged reload says nothing changed"))
        (spit declared (pr-str block-b))
        (let [res (sut/reload! a)]
          (is (= ["escala-dev"] (:profiles (:ok res))))
          (is (= :config-source (:source (:ok res))))
          (is (= {:profiles {:added ["escala-dev"] :removed ["api"]}} (:changed (:ok res))))
          (is (seq (:not-reloaded (:ok res))) "what a reload cannot apply is stated")
          (is (= ["escala-dev"] (:profiles (:body (call a {"command" "reload"})))))
          (is (= #{"escala-dev"} (set (keys (get-in (:ctx @(:state a)) [:settings :compose/profiles]))))
              "B's profile is in the running settings and A's is gone"))
        (finally (addon/shutdown! a))))))

(deftest reload-rereads-the-host-config-file-from-disk
  ;; friction 20261123121830-71404302: the host's cached config hid an edit
  ;; of config.edn until `project config reload` ran first
  (let [dir (temp-dir)
        host-file (io/file dir "config.edn")
        stale-host {:compose/profiles [{:profile/id "api" :profile/dir "/w/shop"}]}
        _ (spit host-file (pr-str {:addons {"hive.compose" stale-host}}))
        a (sut/make-addon (assoc (config dir (stub/engine {}))
                                 :compose/profiles nil
                                 :compose/host-config-file (str host-file)
                                 ;; the host's in-memory copy, never refreshed here
                                 :compose/host-declared-config (constantly stale-host)))]
    (is (:success? (addon/initialize! a stale-host)))
    (try
      (let [same (:body (call a {"command" "reload"}))]
        (is (= ["api"] (:profiles same)))
        (is (= "host-config-file" (:source same)))
        (is (string? (:note same))))
      (spit host-file (pr-str {:addons {"hive.compose" {:compose/profiles [{:profile/id "escala" :profile/dir "/w/escala"}]}}}))
      (let [res (:body (call a {"command" "reload"}))]
        (is (= ["escala"] (:profiles res)) "the edit on disk is what reload runs on")
        (is (= "host-config-file" (:source res)))
        (is (= (str host-file) (get-in res [:config-file :path])))
        (is (true? (get-in res [:config-file :differs-from-host?]))
            "the answer says the host's loaded copy is older than the file"))
      (testing "an unreadable file falls back to the host's copy and says why"
        (spit host-file "{:addons {")
        (let [res (:body (call a {"command" "reload"}))]
          (is (= "host-config" (:source res)))
          (is (string? (get-in res [:config-file :error])))))
      (finally (addon/shutdown! a)))))

(deftest a-project-declares-itself-in-its-own-repository
  ;; friction 20261123121835-70285201: the declaration lived only in the
  ;; host config.edn, outside every repo
  (let [dir (temp-dir)
        repo (io/file dir "funeraria")
        _ (.mkdirs repo)
        _ (spit (io/file repo ".hive-compose.edn")
                (pr-str {:compose/projects [{:project/id "fun-sync" :project/dir "."}]
                         :compose/stacks {"fun-sync" {:stack/id "fun-sync" :stack/consumers ["fun-sync"]}}}))
        extra (io/file dir "extra.edn")
        _ (spit extra (pr-str {:compose/projects [{:project/id "fun-pay" :project/dir (str dir "/pay")}]}))
        a (sut/make-addon (assoc (config dir (stub/engine {}))
                                 :compose/swarm? false
                                 :compose/projects [{:project/id "host-one" :project/dir "/w/h"}]
                                 :compose/include [(str repo) (str extra) (str dir "/absent")]))]
    (is (:success? (addon/initialize! a {})))
    (try
      (let [s (get-in @(:state a) [:ctx :settings])]
        (is (= #{"host-one" "fun-sync" "fun-pay"} (set (keys (:compose/projects s)))))
        (is (= (str repo) (get-in s [:compose/projects "fun-sync" :project/dir]))
            "a relative dir resolves against the file's directory")
        (is (contains? (:compose/stacks s) "fun-sync")))
      (let [res (:body (call a {"command" "reload"}))]
        (is (= [(str dir "/absent")] (mapv :path (filter :error (:includes res))))
            "an include that cannot be read is named, never fatal")
        (is (= 2 (count (remove :error (:includes res))))))
      (finally (addon/shutdown! a)))))

(deftest reload-applies-project-env-and-files-to-active-sections
  (testing "an edited :project/env and :project/files reach new targets and the sections already up"
    (let [dir (temp-dir)
          declared (io/file dir "addon-config.edn")
          proj (fn [env files] {:compose/projects [{:project/id "dc" :project/dir "/w/dc"
                                                   :project/files files :project/env env}]})
          block-a (proj {"SRC" "/a"} ["base.yml"])
          block-b (proj {"SRC" "/b" "TOKEN" {:pass "x/token"}} ["base.yml" "extra.yml"])
          engine (stub/engine {} {} {"dc" {"web" {} "db" {}}})
          _ (spit declared (pr-str block-a))
          a (sut/make-addon (assoc (config dir engine)
                                   :compose/profiles nil
                                   :compose/config-source #(edn/read-string (slurp declared))))]
      (is (:success? (addon/initialize! a block-a)))
      (try
        (is (not (:error? (call a {"command" "up" "target" "dc/web" "env" {"CALL" "1"}}))))
        (spit declared (pr-str block-b))
        (let [rep (:body (call a {"command" "reload"}))
              snap (get-in @(:state (:ctx @(:state a))) [:active "dc/web" :profile])]
          (is (= {:changed ["dc"]} (get-in rep [:changed :projects])))
          (is (= ["dc/web"] (get-in rep [:sections :rebased])))
          (is (= ["base.yml" "extra.yml"] (:profile/files snap)))
          (is (= {"SRC" "/b" "TOKEN" {:pass "x/token"} "CALL" "1"} (:profile/env snap))
              "project env follows the config; the call's own env stays")
          (is (not (re-find #"x/token" (pr-str (:changed rep))))
              "the report names projects, never env values"))
        (let [p (:ok (hive-compose.pipeline.ops/resolve-target (:ctx @(:state a)) "dc/db"))]
          (is (= {"SRC" "/b" "TOKEN" {:pass "x/token"}} (:profile/env p)))
          (is (= ["base.yml" "extra.yml"] (:profile/files p))))
        (finally (addon/shutdown! a))))))
