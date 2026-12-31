(ns hive-compose.pipeline.stack-volumes-test
  "Whose volumes stack-down volumes=true removes: those the run's consumers
   and private instances created, and nothing that only looks like them."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.adapter.cli :as cli]
            [hive-compose.addon :as addon]
            [hive-compose.pipeline.stack-volumes :as stack-volumes]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.port :as port]
            [hive-compose.promote.isolated :as isolated]
            [hive-compose.promote.run-volumes :as run-volumes]
            [hive-compose.stub :as stub]
            [hive-compose.verbs :as verbs]
            [hive-dsl.result :as r])
  (:import (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

;; SPDX-License-Identifier: MIT

(def minute 60000)

(def projects
  {"pg" {:project/id "pg" :project/dir "/w/pg"
         :project/provides {"postgres" {:service "db" :version "16" :env {"PGHOST" "db"}}}}
   "shop" {:project/id "shop" :project/dir "/w/shop" :project/needs {"postgres" {}}}
   "audit" {:project/id "audit" :project/dir "/w/audit"
            :project/needs {"postgres" {:share? false}}}})

(def pg-model
  "db's data volume, two shared by a name of their own, one of which is the
   name compose gives it under the provider's own project, and one external."
  {"name" "pg"
   "volumes" {"data" {}
              "seeds" {"name" "company-seeds"}
              "archive" {"name" "pg_archive"}
              "certs" {"name" "certs" "external" true}}})

(def named-volumes #{"company-seeds" "pg_archive"})

(defn- ctx []
  (let [clock (atom (* 10 minute))
        engine (stub/engine {} {} {"pg" {"db" {}} "shop" {"api" {}} "audit" {"audit" {}}})]
    (stub/model! engine "pg" pg-model)
    {:engine engine
     :settings {:compose/default-ttl-minutes 60 :compose/orphan-ttl-minutes 5 :compose/claim-ttl-minutes 30
                :compose/profiles {} :compose/projects projects
                :compose/stacks {"audit" {:stack/id "audit" :stack/consumers ["audit"]}
                                 "shop" {:stack/id "shop" :stack/consumers ["shop"]}}}
     :state (atom {:active {} :current nil})
     :clock clock
     :now #(deref clock)
     :save! r/ok}))

(defn- up! [c stack run]
  (stub/volume-time! (:engine c) @(:clock c))
  (let [res (stacks/stack-up! c {:stack stack :run run})]
    (is (r/ok? res) (pr-str res))))

(defn- down! [c run opts]
  (let [res (stacks/stack-down! c (assoc opts :run run))]
    (is (r/ok? res) (pr-str res))
    (first (:runs (:ok res)))))

(defn- volume-names [c] (set (keys (stub/volumes (:engine c)))))
(defn- removals [c] (filter #(= :remove-volumes (first %)) (stub/calls (:engine c))))

(deftest a-run-removes-the-volume-its-private-instance-created
  (let [c (ctx)]
    (up! c "audit" "run1")
    (is (= (conj named-volumes "pg-audit-run1_data") (volume-names c)))
    (let [rep (down! c "run1" {:volumes? true})]
      (is (= ["pg-audit-run1_data"] (:removed-volumes rep)))
      (is (= [[:remove-volumes ["pg-audit-run1_data"]]] (removals c)))
      (testing "a volume with a name of its own is shared by every copy, also when
                that is the name compose gives it in the provider's own project"
        (is (= named-volumes (volume-names c)))
        (is (= {"company-seeds" :not-owned "pg_archive" :not-owned} (:kept-because rep)))))))

(deftest without-asking-every-volume-stays
  (testing "a plain down names it"
    (let [c (ctx)]
      (up! c "audit" "run1")
      (let [rep (down! c "run1" {})]
        (is (some #{"pg-audit-run1_data"} (:kept-volumes rep)))
        (is (re-find #"volumes=true" (:volumes-hint rep)))
        (is (re-find #"docker volume rm" (:volumes-hint rep)) "the run is gone: no later stack-down reaches them")
        (is (empty? (removals c))))))
  (testing "the reaper and the end of a test matrix never ask"
    (doseq [end! [#(do (swap! (:clock %) + (* 61 minute)) (stacks/reap! %))
                  #(stacks/end-claim! % "run1" "test:run1:x" {:down? true})]]
      (let [c (ctx)]
        (up! c "audit" "run1")
        (end! c)
        (is (empty? (:stacks @(:state c))) "it did go down")
        (is (contains? (volume-names c) "pg-audit-run1_data"))
        (is (empty? (removals c)))))))

(deftest an-earlier-run-of-the-same-id-keeps-its-data
  (let [c (ctx)]
    (up! c "audit" "run1")
    (down! c "run1" {})
    (swap! (:clock c) + minute)
    (up! c "audit" "run1")
    (let [rep (down! c "run1" {:volumes? true})]
      (is (= :older-than-run (get-in rep [:kept-because "pg-audit-run1_data"])))
      (is (nil? (:removed-volumes rep)))
      (is (contains? (volume-names c) "pg-audit-run1_data")))))

(def audit-model
  "A consumer with a volume compose names and one with a name of its own."
  {"volumes" {"queue" {} "inbox" {"name" "audit_inbox"}}})

(deftest a-consumers-volume-needs-the-same-proof
  (testing "what the run created goes, a volume with a name of its own stays"
    (let [c (ctx)]
      (stub/model! (:engine c) "audit" audit-model)
      (up! c "audit" "run1")
      (let [rep (down! c "run1" {:volumes? true})]
        (is (= ["audit-run1_queue" "pg-audit-run1_data"] (:removed-volumes rep)))
        (is (= :not-owned (get-in rep [:kept-because "audit_inbox"])))
        (is (contains? (volume-names c) "audit_inbox")))))
  (testing "up, plain down, up with the same id: the data of the first run stays"
    (let [c (ctx)]
      (stub/model! (:engine c) "audit" audit-model)
      (up! c "audit" "run1")
      (down! c "run1" {})
      (swap! (:clock c) + minute)
      (up! c "audit" "run1")
      (let [rep (down! c "run1" {:volumes? true})]
        (is (= :older-than-run (get-in rep [:kept-because "audit-run1_queue"])))
        (is (contains? (volume-names c) "audit-run1_queue"))
        (is (empty? (removals c))))))
  (testing "a volume of the run's project that says nothing of a run stays"
    (let [c (ctx)]
      (up! c "audit" "run1")
      (stub/project-volumes! (:engine c) {"audit-run1" #{"by-hand"}})
      (is (= :not-owned (get-in (down! c "run1" {:volumes? true}) [:kept-because "by-hand"])))
      (is (contains? (volume-names c) "by-hand")))))

(deftest a-sibling-run-is-not-touched
  (let [c (ctx)]
    (up! c "audit" "run1")
    (up! c "audit" "run2")
    (down! c "run1" {:volumes? true})
    (is (= (conj named-volumes "pg-audit-run2_data") (volume-names c)))
    (is (contains? (:stacks @(:state c)) "run2"))))

(defn- other-server
  "A second server on the docker daemon of `c`, with a state file of its own."
  [c]
  (assoc c :state (atom {:active {} :current nil})))

(deftest another-servers-run-of-the-same-id-keeps-its-data
  (let [a (ctx)
        b (other-server a)]
    (up! a "audit" "run1")
    (testing "started in the same second, so no time tells them apart"
      (swap! (:clock a) + 400)
      (up! b "audit" "run1")
      (let [rep (down! b "run1" {:volumes? true})]
        (is (= :other-run (get-in rep [:kept-because "pg-audit-run1_data"])))
        (is (contains? (volume-names a) "pg-audit-run1_data"))
        (is (empty? (removals a)))))
    (testing "the server that made it may remove it"
      (is (= ["pg-audit-run1_data"] (:removed-volumes (down! a "run1" {:volumes? true})))))))

(deftest a-shared-instance-gives-up-no-volume
  (let [c (ctx)]
    (up! c "shop" "run1")
    (is (= ["pg_data"] (filter #(= "pg_data" %) (volume-names c))))
    (is (not-any? #(contains? (:labels %) isolated/run-label) (vals (stub/volumes (:engine c)))))
    (down! c "run1" {:volumes? true})
    (is (contains? (volume-names c) "pg_data"))
    (is (empty? (removals c)))))

(deftest a-failed-down-removes-nothing
  (let [c (ctx)]
    (up! c "audit" "run1")
    (stub/fail! (:engine c) :down-project)
    (is (= :compose/stack-down-incomplete
           (:error (stacks/stack-down! c {:run "run1" :volumes? true}))))
    (is (contains? (volume-names c) "pg-audit-run1_data"))
    (is (empty? (removals c)))
    (testing "and the retry does"
      (swap! (:world (:engine c)) assoc :fail #{})
      (is (= ["pg-audit-run1_data"] (:removed-volumes (down! c "run1" {:volumes? true})))))))

(deftest a-run-that-failed-to-start-keeps-its-volumes-until-asked
  (let [c (ctx)]
    (stub/health! (:engine c) "audit-run1" "audit" :unhealthy)
    (stub/volume-time! (:engine c) @(:clock c))
    (is (r/err? (stacks/stack-up! c {:stack "audit" :run "run1"})))
    (is (contains? (volume-names c) "pg-audit-run1_data"))
    (is (= ["pg-audit-run1_data"] (:removed-volumes (down! c "run1" {:volumes? true}))))))

(deftest a-down-of-a-starting-run-says-that-its-volumes-stay
  (doseq [opts [{:volumes? true} {}]]
    (let [c (ctx)
          in-pg (promise)
          go-on (promise)]
      (up! c "audit" "run2")
      (stub/on-call! (:engine c) (fn [[m p]] (when (= [:up-project "pg-audit-run1"] [m p])
                                               (deliver in-pg true) @go-on)))
      (let [up (future (stacks/stack-up! c {:stack "audit" :run "run1"}))
            _ (is (deref in-pg 5000 false))
            down (:ok (stacks/stack-down! c (assoc opts :run "run1")))]
        (is (= ["run1"] (:cancelling down)))
        (is (= (boolean (:volumes? opts)) (boolean (some->> (:volumes-note down) (re-find #"volumes=true"))))
            "only when it was asked, and then never dropped without a word")
        (stub/on-call! (:engine c) nil)
        (deliver go-on true)
        (let [res (deref up 10000 :timeout)]
          (is (= :compose/stack-up-cancelled (:error res)) (pr-str res))
          (is (some #{"pg-audit-run1_data"} (:kept-volumes res)) "the stack-up names what stayed"))
        (is (contains? (volume-names c) "pg-audit-run1_data"))
        (is (empty? (removals c)))))))

(deftest a-down-of-a-stack-tells-the-starting-run-from-the-others
  (let [c (ctx)]
    (up! c "audit" "run1")
    (up! c "audit" "run2")
    (swap! (:state c) assoc-in [:stacks "run2" :status] :starting)
    (let [down (:ok (stacks/stack-down! c {:stack "audit" :volumes? true}))]
      (is (= ["run1"] (map :run (:runs down))))
      (is (= ["pg-audit-run1_data"] (:removed-volumes (first (:runs down)))))
      (is (= ["run2"] (:cancelling down)))
      (is (re-find #"volumes=true" (str (:volumes-note down)))))))

(deftest what-cannot-be-proven-stays
  (testing "a provider whose model cannot be read labels nothing"
    (let [c (ctx)]
      (stub/fail! (:engine c) :model)
      (up! c "audit" "run1")
      (is (= :not-owned (get-in (down! c "run1" {:volumes? true}) [:kept-because "pg-audit-run1_data"])))))
  (testing "facts docker does not give"
    (let [c (ctx)]
      (up! c "audit" "run1")
      (stub/fail! (:engine c) :volume-facts)
      (is (= :labels-unknown (get-in (down! c "run1" {:volumes? true}) [:kept-because "pg-audit-run1_data"])))
      (is (empty? (removals c)))))
  (testing "a project whose volumes docker does not list is named, not passed over"
    (let [c (ctx)]
      (up! c "audit" "run1")
      (stub/fail! (:engine c) :project-volumes)
      (is (= "audit-run1" (get-in (down! c "run1" {:volumes? true}) [:volumes-error :compose-project])))
      (is (empty? (removals c)))))
  (testing "a volume docker refuses to remove is named as kept, with the refusal"
    (let [c (ctx)]
      (up! c "audit" "run1")
      (swap! (:world (:engine c)) assoc-in [:volumes "pg-audit-run1_data" :in-use?] true)
      (let [rep (down! c "run1" {:volumes? true})]
        (is (some #{"pg-audit-run1_data"} (:kept-volumes rep)))
        (is (= :docker-refused (get-in rep [:kept-because "pg-audit-run1_data"])))
        (is (re-find #"in use" (get-in rep [:volumes-error :stderr])))))))

;; ---------------------------------------------------------------------------
;; the files of the up decide

(defn- fresh-dir []
  (str (Files/createTempDirectory "hc-stack-volumes" (make-array FileAttribute 0))))

(defn- pg-with-files
  "`ctx` whose project pg names no :project/files, in a dir that holds a
   compose file and its override partner: `base` is what the first one says,
   `both` what compose reads when it is given no -f."
  [base both]
  (let [dir (io/file (fresh-dir) "pg")
        c (assoc-in (ctx) [:settings :compose/projects "pg" :project/dir] (str dir))]
    (doseq [f ["compose.yaml" "compose.override.yaml"]]
      (io/make-parents (io/file dir f))
      (spit (io/file dir f) ""))
    (stub/file-model! (:engine c) "pg" ["compose.yaml"] base)
    (stub/file-model! (:engine c) "pg" [] both)
    c))

(deftest a-volume-is-labelled-as-the-files-of-the-up-say
  (testing "the base file names it by hand, the partner the up does not read gives compose's name"
    (let [c (pg-with-files {"volumes" {"data" {"name" "pg_data"}}} {"volumes" {"data" {}}})]
      (up! c "audit" "run1")
      (is (nil? (get-in (stub/volumes (:engine c)) ["pg_data" :labels isolated/run-label])))
      (is (= {"pg_data" :not-owned} (:kept-because (down! c "run1" {:volumes? true}))))
      (is (contains? (volume-names c) "pg_data"))
      (is (empty? (removals c)))))
  (testing "the base file says external, the partner does not: the run comes up"
    (let [c (pg-with-files {"volumes" {"data" {} "certs" {"external" true}}}
                           {"volumes" {"data" {} "certs" {}}})]
      (up! c "audit" "run1")
      (is (= ["pg-audit-run1_data"] (:removed-volumes (down! c "run1" {:volumes? true})))))))

(deftest the-model-is-read-from-the-files-the-up-names
  (doseq [[files expected] [[nil ["compose.yaml"]]
                            [["base.yml" "local.yml"] ["base.yml" "local.yml"]]]]
    (let [dir (fresh-dir)
          calls (atom [])
          engine (cli/make-engine
                  {:compose/stack-dir (fresh-dir)
                   :exec (fn [argv _]
                           (swap! calls conj argv)
                           (r/ok {:exit 0 :stderr ""
                                  :stdout (json/write-str {"name" "pg-run1" "volumes" {"data" {"name" "pg-run1_data"}}})}))})
          spec (cond-> {:project "pg-run1" :dir dir :services ["db"] :labels {"hive.run" "run1"}}
                 files (assoc :files files))
          named (fn [argv] (map second (filter #(= "-f" (first %)) (partition 2 1 argv))))]
      (doseq [f ["compose.yaml" "compose.override.yaml"]] (spit (io/file dir f) ""))
      (port/-up-project! engine (stack-volumes/labelled spec engine {:rid "run1" :token "t1"} "pg"))
      (let [[model up] @calls]
        (is (some #{"config"} model))
        (is (some #{"up"} up))
        (is (= expected (named model)))
        (is (= expected (butlast (named up))) "then the override")))))

(deftest a-volume-named-by-hand-stays-whatever-its-labels-say
  (let [c (ctx)]
    (up! c "audit" "run1")
    (swap! (:world (:engine c)) update :volumes
           #(-> % (assoc "pg_data" (get % "pg-audit-run1_data")) (dissoc "pg-audit-run1_data")))
    (is (= :not-owned (get-in (down! c "run1" {:volumes? true}) [:kept-because "pg_data"])))
    (is (contains? (volume-names c) "pg_data"))
    (is (empty? (removals c)))))

;; ---------------------------------------------------------------------------
;; other agents' claims

(deftest another-agents-claim-keeps-the-volumes
  (let [claimed (fn [] (let [c (ctx)]
                         (up! c "audit" "run1")
                         (is (r/ok? (stacks/claim! c "run1" "a2" {})))
                         c))
        removed? (fn [c opts] (= ["pg-audit-run1_data"] (:removed-volumes (down! c "run1" (assoc opts :volumes? true)))))]
    (testing "refused before anything is taken down, naming who holds the run"
      (doseq [agent ["a1" nil]]
        (let [c (claimed)
              res (stacks/stack-down! c {:run "run1" :volumes? true :agent agent})]
          (is (= :compose/held-by-another-section (:error res)))
          (is (= [{:run "run1" :agents ["a2"]}] (:holders res)))
          (is (contains? (:stacks @(:state c)) "run1"))
          (is (not-any? #(= :down-project (first %)) (stub/calls (:engine c))))
          (is (empty? (removals c))))))
    (testing "the caller's own claim, allow_shared and a claim that ended do not hold it"
      (is (removed? (claimed) {:agent "a2"}))
      (is (removed? (claimed) {:agent "a1" :allow-shared? true}))
      (let [c (claimed)]
        (swap! (:clock c) + (* 31 minute))
        (is (removed? c {:agent "a1"}))))
    (testing "a down that asks nothing of the volumes goes on as ever"
      (is (some #{"pg-audit-run1_data"} (:kept-volumes (down! (claimed) "run1" {:agent "a1"})))))))

(deftest a-claim-on-one-run-of-the-stack-refuses-the-whole-call
  (let [c (ctx)]
    (up! c "audit" "run1")
    (up! c "audit" "run2")
    (stacks/claim! c "run2" "a2" {})
    (swap! (:state c) assoc-in [:stacks "run1" :status] :starting)
    (is (= [{:run "run2" :agents ["a2"]}]
           (:holders (stacks/stack-down! c {:stack "audit" :volumes? true :agent "a1"}))))
    (is (nil? (get-in @(:state c) [:stacks "run1" :cancel-requested?])) "and cancels no run")))

(deftest a-claim-made-while-the-down-waits-counts
  (let [c (ctx)
        worker (promise)
        blocked? #(= Thread$State/BLOCKED (.getState ^Thread %))]
    (up! c "audit" "run1")
    (let [down (locking (:state c)
                 (let [down (future (deliver worker (Thread/currentThread))
                                    (stacks/stack-down! c {:run "run1" :volumes? true :agent "a1"}))]
                   (loop [tries 500]
                     (when (and (pos? tries) (not (blocked? @worker)))
                       (Thread/sleep 10)
                       (recur (dec tries))))
                   (is (blocked? @worker))
                   (stacks/claim! c "run1" "a2" {})
                   down))]
      (is (= :compose/held-by-another-section (:error (deref down 10000 :timeout))))
      (is (contains? (volume-names c) "pg-audit-run1_data")))))

(deftest the-verb-says-who-asks
  (let [run (:verb/run (verbs/lookup "stack-down"))
        c (ctx)]
    (up! c "audit" "run1")
    (stacks/claim! c "run1" "a2" {})
    (is (= :compose/held-by-another-section (:error (run {:ctx c} {"run" "run1" "volumes" true "agent_id" "a1"}))))
    (is (r/ok? (run {:ctx c} {"run" "run1" "volumes" true "agent_id" "a1" "allow_shared" true}))))
  (is (every? (get addon/command-params "stack-down") ["agent" "allow_shared"])))

(deftest every-label-counts-and-so-does-the-name
  (let [e {:run "run1" :token "t1" :started-at 5500}
        labels (merge {isolated/project-label "pg-audit-run1" isolated/volume-label "data"}
                      (run-volumes/ownership-labels "pg" {:rid "run1" :token "t1"}))
        why #(run-volumes/why-kept e "pg-audit-run1" "pg-audit-run1_data" %)]
    (is (nil? (why {:labels labels :created-at 9000})))
    (doseq [nm ["pg_data" "data" "pg-audit-run1_data2" "pg-audit-run1_"]]
      (is (= :not-owned (run-volumes/why-kept e "pg-audit-run1" nm {:labels labels :created-at 9000})) nm))
    (doseq [k (keys (dissoc labels run-volumes/token-label))]
      (is (= :not-owned (why {:labels (dissoc labels k) :created-at 9000})) k)
      (when (#{isolated/project-label isolated/run-label} k)
        (is (= :not-owned (why {:labels (assoc labels k "other") :created-at 9000})) k)))
    (testing "the token of another run, or none on either side"
      (is (= :other-run (why {:labels (assoc labels run-volumes/token-label "t2") :created-at 9000})))
      (is (= :other-run (why {:labels (dissoc labels run-volumes/token-label) :created-at 9000})))
      (is (= :other-run (run-volumes/why-kept (dissoc e :token) "pg-audit-run1" "pg-audit-run1_data"
                                              {:labels (dissoc labels run-volumes/token-label) :created-at 9000}))))
    (is (= :not-owned (why {:labels {} :created-at 9000})))
    (is (= :labels-unknown (why nil)))
    (is (= :age-unknown (why {:labels labels})))
    (is (= :older-than-run (why {:labels labels :created-at 4000})))
    (is (nil? (why {:labels labels :created-at 5000})) "docker cuts the time to the second")))
