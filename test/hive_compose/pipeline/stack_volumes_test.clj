(ns hive-compose.pipeline.stack-volumes-test
  "Whose volumes stack-down volumes=true removes: those a run's private
   instance created, and nothing that only looks like them."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.promote.isolated :as isolated]
            [hive-compose.promote.run-volumes :as run-volumes]
            [hive-compose.stub :as stub]
            [hive-dsl.result :as r]))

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

(deftest every-label-counts-and-the-name-does-not
  (let [e {:run "run1" :token "t1" :started-at 5500}
        labels (merge {isolated/project-label "pg-audit-run1" isolated/volume-label "data"}
                      (run-volumes/ownership-labels "pg" {:rid "run1" :token "t1"}))
        why #(run-volumes/why-kept e "pg-audit-run1" %)]
    (is (nil? (why {:labels labels :created-at 9000})))
    (doseq [k (keys (dissoc labels run-volumes/token-label))]
      (is (= :not-owned (why {:labels (dissoc labels k) :created-at 9000})) k)
      (when (#{isolated/project-label isolated/run-label} k)
        (is (= :not-owned (why {:labels (assoc labels k "other") :created-at 9000})) k)))
    (testing "the token of another run, or none on either side"
      (is (= :other-run (why {:labels (assoc labels run-volumes/token-label "t2") :created-at 9000})))
      (is (= :other-run (why {:labels (dissoc labels run-volumes/token-label) :created-at 9000})))
      (is (= :other-run (run-volumes/why-kept (dissoc e :token) "pg-audit-run1"
                                              {:labels (dissoc labels run-volumes/token-label) :created-at 9000}))))
    (is (= :not-owned (why {:labels {} :created-at 9000})))
    (is (= :labels-unknown (why nil)))
    (is (= :age-unknown (why {:labels labels})))
    (is (= :older-than-run (why {:labels labels :created-at 4000})))
    (is (nil? (why {:labels labels :created-at 5000})) "docker cuts the time to the second")))
