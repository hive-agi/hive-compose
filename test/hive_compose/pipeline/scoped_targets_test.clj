(ns hive-compose.pipeline.scoped-targets-test
  "Scoped target resolution and the generated-path preflight, over a passive
   two-project fixture: an unrelated registered project whose files are GONE
   sits beside the one a call asks about. Nothing here runs compose, touches a
   real project or creates a path — the engine is the stub and the existence
   port is a set of paths.

   Peer friction 20261127232230-6ec2205f, card 20261127232655-080f2461."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.pipeline.ops :as ops]
            [hive-compose.pipeline.suites :as suites]
            [hive-compose.port :as port]
            [hive-compose.promote.config :as config]
            [hive-compose.promote.profile :as profile]
            [hive-compose.stub :as stub]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def present
  "Every path this fixture pretends exists: the healthy project's dir, its
   compose file, and the generated path it declares. Anything else is missing,
   including the whole of the broken project."
  #{"/w/dc-inventory"
    "/w/dc-inventory/compose.yaml"
    "/w/dc-inventory/.recortes/seed.json"
    "/w/healthy"
    "/w/healthy/compose.yaml"})

(defn- exists? [p] (if (contains? present p) :present :missing))

(def inventory
  "A healthy project. `.recortes/seed.json` is generated (declared, and there);
   `.recortes/cache` is generated and NOT there, so the row says what produces
   it and where that is declared."
  {:project/id "dc-inventory"
   :project/dir "/w/dc-inventory"
   :project/files ["compose.yaml"]
   :project/generated [{:generated/path ".recortes/seed.json"
                        :generated/generator "bb recortes:seed"}
                       {:generated/path ".recortes/cache"
                        :generated/generator "bb recortes:cache"
                        :generated/manifest "bb.edn"}]})

(def flores
  "The unrelated project somebody else registered: its checkout is gone."
  {:project/id "fun-flores"
   :project/dir "/w/fun-flores"
   :project/files ["compose.yaml"]
   :project/generated [{:generated/path ".recortes"
                        :generated/generator "bb recortes:all"
                        :generated/manifest "bb.edn"}]})

(def settings
  {:compose/default-ttl-minutes 60
   :compose/default-idle-action :stop
   :compose/profiles {}
   :compose/projects {"dc-inventory" inventory
                      "fun-flores" flores}})

(defn- ctx
  "The passive context: the stub engine knows both projects' services, and the
   existence port is `exists?`."
  ([] (ctx exists?))
  ([probe]
   (let [clock (atom 0)]
     {:engine (stub/engine {} {}
                           {"dc-inventory" {"postgres" {} "api" {:deps ["postgres"]}}
                            "fun-flores" {"flores-web" {}}})
      :settings settings
      :state (atom {:active {} :current nil})
      :now #(deref clock)
      :clock clock
      :exists? probe})))

(defn- rows-by-project [res]
  (into {} (map (juxt :project identity)) (:ok res)))

(deftest global-targets-reads-every-project-as-before
  (testing "the whole-config entry point keeps its answer and its order"
    (let [res (ops/targets (ctx))]
      (is (r/ok? res))
      (is (= ["dc-inventory" "fun-flores"] (mapv :project (:ok res)))
          "alphabetical, both projects present")))
  (testing "every row carries the keys it always did"
    (let [row (get (rows-by-project (ops/targets (ctx))) "dc-inventory")]
      (is (= #{"postgres" "api"} (set (:always-on row))))
      (is (= [] (:profiles row))))))

(deftest scoped-targets-never-reads-an-unrelated-project
  (testing "project=dc-inventory answers only dc-inventory"
    (let [res (ops/targets (ctx) "dc-inventory")]
      (is (r/ok? res))
      (is (= ["dc-inventory"] (mapv :project (:ok res))))))
  (testing "and it SUCCEEDS even though fun-flores has no checkout at all:
            the broken neighbour cannot fail a scoped call"
    (let [res (ops/targets (ctx) "dc-inventory")]
      (is (r/ok? res))
      (is (not-any? #(= "fun-flores" (:project %)) (:ok res)))))
  (testing "the unscoped call still lists both: scoping is opt-in, not a
            change to the global entry point"
    (is (= 2 (count (:ok (ops/targets (ctx))))))
    (is (= 2 (count (:ok (ops/targets (ctx) "all")))) "all is the global listing")))
  (testing "several projects, comma or plus separated"
    (is (= ["dc-inventory" "fun-flores"]
           (mapv :project (:ok (ops/targets (ctx) "dc-inventory,fun-flores")))))
    (is (= ["dc-inventory"]
           (mapv :project (:ok (ops/targets (ctx) "dc-inventory+dc-inventory"))))
        "a repeat is one project"))
  (testing "a name nobody configures is refused, naming what is configured"
    (let [res (ops/targets (ctx) "nope")]
      (is (= :compose/unknown-project (:error res)))
      (is (= "nope" (:project res)))
      (is (= ["dc-inventory" "fun-flores"] (:known res)))))

(deftest a-scoped-call-does-not-read-the-unrelated-project-at-all
  (let [real (:engine (ctx))
        ;; an engine that refuses the unrelated project the way a dead checkout
        ;; does: any read of fun-flores fails the call
        picky (reify hive-compose.port/IComposeEngine
                (-listed [_ p]
                  (if (= "fun-flores" (hive-compose.promote.profile/project p))
                    (r/err :compose/command-failed {:exit 1 :stderr "no such directory"})
                    (hive-compose.port/-listed real p)))
                (-profiles [_ p]
                  (if (= "fun-flores" (hive-compose.promote.profile/project p))
                    (r/err :compose/command-failed {:exit 1 :stderr "no such directory"})
                    (hive-compose.port/-profiles real p))))
        c (assoc (ctx) :engine picky)]
    (testing "the scoped call never reads fun-flores, so it succeeds"
      (is (r/ok? (ops/targets c "dc-inventory")))
      (is (= ["dc-inventory"] (mapv :project (:ok (ops/targets c "dc-inventory"))))))
    (testing "the global call still reads everything, so it answers that project's failure"
      (let [res (ops/targets c)]
        (is (r/err? res))
        (is (= "fun-flores" (:project res)))))))

(deftest a-missing-generated-path-is-reported-not-created
  (let [row (get (rows-by-project (ops/targets (ctx) "dc-inventory")) "dc-inventory")]
    (testing "the generated entries that are there are not reported"
      (is (not-any? #(= "/w/dc-inventory/.recortes/seed.json" (:path %)) (:generated row))))
    (testing "the one that is not there names project, resolved path, generator
              and the manifest declaring it"
      (is (= [{:reason :compose/generated-missing
               :project "dc-inventory"
               :path "/w/dc-inventory/.recortes/cache"
               :generator "bb recortes:cache"
               :manifest "/w/dc-inventory/bb.edn"}]
             (:generated row))))
    (testing "nothing on disk was touched: the port is a set, and the set is unchanged"
      (is (not (contains? present "/w/dc-inventory/.recortes/cache"))))))

(deftest a-generated-path-with-no-manifest-declared-still-reports-what-is-known
  (let [c (assoc-in (ctx) [:settings :compose/projects "dc-inventory" :project/generated]
                    [{:generated/path ".recortes"}])
        row (get (rows-by-project (ops/targets c "dc-inventory")) "dc-inventory")]
    (is (= [{:reason :compose/generated-missing
             :project "dc-inventory"
             :path "/w/dc-inventory/.recortes"}]
           (:generated row))
        "no generator and no manifest are invented")))

;; ---------------------------------------------------------------------------
;; the plan and the test dry run answer the same preflight

(deftest plan-and-test-dry-run-agree-about-a-stacks-generated-inputs
  (let [c (ctx)
        ;; one suite that applies to dc-inventory, so the matrix has a cell
        c (assoc-in c [:settings :compose/suites]
                    {"unit" {:suite/id "unit" :suite/dir "/w/dc-inventory"
                             :suite/projects ["dc-inventory"]
                             :suite/runner :command :suite/command ["bb" "test"]}})
        ;; the plan's own view: mark-plan reads stack-projects, so give the
        ;; stack both projects (the broken one included) and scope the plan to
        ;; dc-inventory only through the matrix
        settings' (:settings c)
        plan-probs (config/project-problems settings' ["dc-inventory"] (:exists? c))
        dry (suites/test! c {:suites "unit" :projects "dc-inventory" :dry-run? true
                             :run "fl02resumepreflight"})]
    (testing "the shared preflight names the missing generated path once"
      (is (= [{:reason :compose/generated-missing
               :project "dc-inventory"
               :path "/w/dc-inventory/.recortes/cache"
               :generator "bb recortes:cache"
               :manifest "/w/dc-inventory/bb.edn"}]
             plan-probs)))
    (testing "the dry run carries the same problem, and refuses to call the cell runnable"
      (is (r/ok? dry))
      (is (= plan-probs (:problems (:ok dry)))
          "plan and test dry_run answer the identical preflight")
      (is (false? (:runnable? (:ok dry))))
      (is (= [{:suite/id "unit" :project "dc-inventory"}] (:cells (:ok dry)))
          "the matrix itself is still answered")
      (is (= "fl02resumepreflight" (:run (:ok dry))) "the runner/cell spec is still answered"))
    (testing "a healthy project leaves the dry run runnable and the plan clean"
      (let [healthy (assoc-in c [:settings :compose/projects "dc-inventory" :project/generated] [])
            dry' (suites/test! healthy {:suites "unit" :projects "dc-inventory" :dry-run? true
                                        :run "fl02resumeprefligh2"})]
        (is (nil? (:problems (:ok dry'))))
        (is (not (contains? (:ok dry') :runnable?)) "no verdict key unless there is a problem")))))

(deftest the-plan-side-reads-only-the-projects-the-stack-brings-up
  (testing "an unrelated broken project cannot fail a stack that does not run it"
    (let [c (ctx)
          settings' (assoc (:settings c) :compose/stacks
                           {"inv" {:stack/id "inv" :stack/consumers ["dc-inventory"]}})]
      (is (= [{:reason :compose/generated-missing
               :project "dc-inventory"
               :path "/w/dc-inventory/.recortes/cache"
               :generator "bb recortes:cache"
               :manifest "/w/dc-inventory/bb.edn"}]
             (config/plan-problems settings' "inv" (:exists? c)))
          "fun-flores is not in the stack, so its dead checkout is not read"))
    (testing "asking for the broken project alone still reports it, actionably"
      (let [c (ctx)
            settings' (assoc (:settings c) :compose/stacks
                             {"fl" {:stack/id "fl" :stack/consumers ["fun-flores"]}})]
        (is (= [{:reason :compose/project-missing :project "fun-flores" :missing :dir
                 :paths ["/w/fun-flores"]}
                {:reason :compose/generated-missing :project "fun-flores"
                 :path "/w/fun-flores/.recortes" :generator "bb recortes:all"
                 :manifest "/w/fun-flores/bb.edn"}]
               (config/plan-problems settings' "fl" (:exists? c)))
            "the dead checkout AND the generated path behind it: both, not just the first")))))

(deftest the-plan-text-says-what-generates-the-missing-path
  (let [res (config/mark-plan {:ok {:text "plan"}}
                              (assoc (:settings (ctx)) :compose/stacks
                                     {"inv" {:stack/id "inv" :stack/consumers ["dc-inventory"]}})
                              "inv" (:exists? (ctx)))]
    (is (re-find #"GENERATED: project dc-inventory needs /w/dc-inventory/\.recortes/cache"
                 (get-in res [:ok :text])))
    (is (re-find #"generator bb recortes:cache" (get-in res [:ok :text]))
        "the line names what produces it")
    (is (re-find #"declared in /w/dc-inventory/bb\.edn" (get-in res [:ok :text]))
        "and where that is declared")
    (is (= {:ok {:text "plan"}} (config/mark-plan {:ok {:text "plan"}} (:settings (ctx)) "unknown" (:exists? (ctx))))
        "an unknown stack: the plan unchanged")))
