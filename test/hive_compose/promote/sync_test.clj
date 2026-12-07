(ns hive-compose.promote.sync-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-compose.promote.sync :as sync]))

;; SPDX-License-Identifier: MIT

(defn- entry [touch & {:as claims}]
  (cond-> {:profile {:profile/id "p"} :started-at 0 :last-touch touch}
    (seq claims) (assoc :claims (into {} (map (fn [[k seen]] [k {:since 0 :seen seen}])) claims))))

(defn- tomb
  "A per-run tombstone written at `at` (epoch ms)."
  [at]
  {:at at :by "ling-1" :reason :stack-down})

(deftest one-side-changes-win
  (let [base {:active {"a" (entry 1)} :current "a"}]
    (testing "theirs added an entry"
      (is (= {"a" (entry 1) "b" (entry 2)}
             (:active (sync/merge-state base base (assoc-in base [:active "b"] (entry 2)))))))
    (testing "mine removed an entry, theirs left it alone"
      (is (= {} (:active (sync/merge-state base (update base :active dissoc "a") base)))))
    (testing "theirs removed an entry, mine left it alone"
      (is (= {} (:active (sync/merge-state base base (update base :active dissoc "a"))))))
    (testing ":current follows the side that changed it"
      (is (= "b" (:current (sync/merge-state base base (assoc base :current "b")))))
      (is (= "c" (:current (sync/merge-state base (assoc base :current "c") base)))))))

(deftest stack-runs-merge-like-entries-and-stay-optional
  (let [base {:active {} :current nil}]
    (is (not (contains? (sync/merge-state base base base) :stacks)) "an old state file gains no key")
    (is (= {"r1x" (entry 2)}
           (:stacks (sync/merge-state base base (assoc base :stacks {"r1x" (entry 2)}))))
        "theirs started a run")
    (let [b (assoc base :stacks {"r1x" (entry 1 "a" 1)})]
      (is (= #{"a" "b"}
             (set (keys (get-in (sync/merge-state b (assoc b :stacks {"r1x" (entry 4 "a" 4)})
                                                  (assoc b :stacks {"r1x" (entry 3 "a" 1 "b" 3)}))
                                [:stacks "r1x" :claims]))))
          "claims of a run from both sides survive")
      (is (= {} (:stacks (sync/merge-state b (assoc b :stacks {} :stack-tombstones {"r1x" (tomb 5)}) b)))
          "mine took the run down and buried it"))))

;; ---------------------------------------------------------------------------
;; per-run tombstones (card 20261123154055-78bb6d45): absence never removes a run

(deftest a-stale-writer-saving-no-runs-keeps-a-live-run
  (let [b {:active {} :current nil :stacks {"r1x" (entry 1 "a" 1)}}]
    (testing "mine saved :stacks {} with no tombstone: the run stays"
      (is (= {"r1x" (entry 1 "a" 1)} (:stacks (sync/merge-state b (assoc b :stacks {}) b)))))
    (testing "theirs saved :stacks {} with no tombstone: the run stays"
      (is (= {"r1x" (entry 1 "a" 1)} (:stacks (sync/merge-state b b (assoc b :stacks {}))))))
    (testing "both sides lost it, neither buried it: base keeps it"
      (is (= {"r1x" (entry 1 "a" 1)} (:stacks (sync/merge-state b (assoc b :stacks {}) (dissoc b :stacks))))))
    (testing "a side without the :stacks key never removes a run"
      (is (= {"r1x" (entry 1 "a" 1)} (:stacks (sync/merge-state b (dissoc b :stacks) b)))))))

(deftest a-tombstone-removes-the-run-from-either-side
  (let [b {:active {} :current nil :stacks {"r1x" (entry 1)}}
        down (assoc b :stacks {} :stack-tombstones {"r1x" (tomb 5)})]
    (testing "theirs took the run down, mine still holds it unchanged"
      (let [m (sync/merge-state b b down)]
        (is (= {} (:stacks m)))
        (is (= {"r1x" (tomb 5)} (:stack-tombstones m)) "the tombstone is kept")))
    (testing "mine took the run down, theirs still holds it unchanged"
      (is (= {} (:stacks (sync/merge-state b down b)))))
    (testing "theirs took it down while mine changed it (a claim renewal)"
      (is (= {} (:stacks (sync/merge-state b (assoc b :stacks {"r1x" (entry 4 "a" 4)}) down)))))))

(deftest a-run-started-after-its-tombstone-lives
  (let [b {:active {} :current nil :stacks {} :stack-tombstones {"r1x" (tomb 5)}}
        again (assoc-in b [:stacks "r1x"] (assoc (entry 7) :started-at 7))]
    (is (= #{"r1x"} (set (keys (:stacks (sync/merge-state b again b)))))
        "the same run id brought up again after the down")))

(deftest tombstones-merge-and-compact
  (let [b {:active {} :current nil :stack-tombstones {"r1x" (tomb 1)}}]
    (testing "a tombstone from each side lands, the later one wins a key both wrote"
      (is (= {"r1x" (tomb 4) "r2x" (tomb 3)}
             (:stack-tombstones (sync/merge-state b (assoc-in b [:stack-tombstones "r1x"] (tomb 4))
                                                  (-> b
                                                      (assoc-in [:stack-tombstones "r1x"] (tomb 2))
                                                      (assoc-in [:stack-tombstones "r2x"] (tomb 3))))))))
    (testing "an older file without the key keeps the tombstones"
      (is (= {"r1x" (tomb 1)} (:stack-tombstones (sync/merge-state b (dissoc b :stack-tombstones) b)))))
    (testing "a compaction by one side sticks"
      (is (= {} (:stack-tombstones (sync/merge-state b (assoc b :stack-tombstones {}) b)))))
    (testing "an old state gains no key"
      (is (not (contains? (sync/merge-state {:active {}} {:active {}} {:active {}}) :stack-tombstones)))))
  (testing "compact drops tombstones older than the bound"
    (is (= {"new" (tomb 90)}
           (sync/compact-tombstones {"old" (tomb 10) "new" (tomb 90)} 100 50))))
  (testing "bury records the tombstone and compacts the rest"
    (is (= {"r2x" {:at 100 :by "reaper" :reason :idle}}
           (sync/bury {"old" (tomb 10)} "r2x" {:by "reaper" :reason :idle} 100 50)))))

(def ^:private run-ids ["r1x" "r2x" "r3x"])

(def ^:private gen-entry
  (gen/let [start (gen/choose 0 9)
            touch (gen/choose 0 9)
            claims (gen/map (gen/elements ["a" "b"]) (gen/choose 0 9) {:max-elements 2})]
    (cond-> {:started-at start :last-touch touch}
      (seq claims) (assoc :claims (into {} (map (fn [[k s]] [k {:since 0 :seen s}])) claims)))))

(def ^:private gen-side
  (gen/let [stacks (gen/map (gen/elements run-ids) gen-entry {:max-elements 3})
            tombs (gen/map (gen/elements run-ids) (gen/fmap tomb (gen/choose 0 9)) {:max-elements 2})
            has-stacks? gen/boolean
            has-tombs? gen/boolean]
    (cond-> {:active {} :current nil}
      has-stacks? (assoc :stacks stacks)
      has-tombs? (assoc :stack-tombstones tombs))))

(defn- holds [st k] (get-in st [:stacks k]))

(defspec a-run-is-only-lost-to-a-tombstone 500
  (prop/for-all [base gen-side mine gen-side theirs gen-side]
    (let [m (sync/merge-state base mine theirs)
          tombs (:stack-tombstones m)
          ids (set (mapcat (comp keys :stacks) [base mine theirs]))]
      (and
       ;; never lost: a run some side holds stays unless a tombstone of the
       ;; merge buries one of the entries the sides hold for it
       (every? (fn [k] (or (contains? (:stacks m) k)
                           (every? #(if-let [e (holds % k)] (sync/buried? (get tombs k) e) true)
                                   [base mine theirs])))
               ids)
       ;; in particular: a run in base and in one side, for which no side
       ;; holds a tombstone, is never lost (absence alone never removes)
       (every? (fn [k] (or (contains? (:stacks m) k)
                           (not (and (holds base k) (or (holds mine k) (holds theirs k))))
                           (some #(get-in % [:stack-tombstones k]) [base mine theirs])))
               ids)
       ;; never invented, never kept buried
       (every? ids (keys (:stacks m)))
       (not-any? (fn [[k e]] (sync/buried? (get tombs k) e)) (:stacks m))
       ;; a tombstone one side added is never lost
       (every? (fn [[k t]] (or (= t (get-in base [:stack-tombstones k])) (contains? tombs k)))
               (concat (:stack-tombstones mine) (:stack-tombstones theirs)))))))

(deftest preexistence-marks-merge-by-service
  (let [b {:active {} :current nil :preexisting {"infra/kafka" #{"kafka"}}}]
    (is (= {"infra/kafka" #{"kafka"} "infra/pg" #{"db"}}
           (:preexisting (sync/merge-state b (dissoc b :preexisting)
                                           (assoc-in b [:preexisting "infra/pg"] #{"db"}))))
        "a side without the key never removes a mark")
    (is (= {"infra/pg" #{"db"}}
           (:preexisting (sync/merge-state b (assoc b :preexisting {})
                                           (assoc-in b [:preexisting "infra/pg"] #{"db"}))))
        "a reconciled removal sticks, an addition from the other side lands")
    (is (= {"infra/kafka" #{"kafka" "zookeeper"}}
           (:preexisting (sync/merge-state b (update-in b [:preexisting "infra/kafka"] conj "zookeeper") b))))))

(deftest both-sides-changed-an-entry
  (let [base {:active {"a" (entry 1 "x" 1)}}
        mine {:active {"a" (entry 5 "x" 5)}}
        theirs {:active {"a" (entry 3 "x" 1 "y" 3)}}
        a (get-in (sync/merge-state base mine theirs) [:active "a"])]
    (is (= 5 (:last-touch a)))
    (is (= #{"x" "y"} (set (keys (:claims a)))) "a claim from each side survives")
    (is (= 5 (get-in a [:claims "x" :seen])))))

(deftest removal-against-a-change-keeps-the-entry
  (let [base {:active {"a" (entry 1)}}
        claimed {:active {"a" (entry 4 "x" 4)}}]
    (is (= (entry 4 "x" 4) (get-in (sync/merge-state base {:active {}} claimed) [:active "a"])))
    (is (= (entry 4 "x" 4) (get-in (sync/merge-state base claimed {:active {}}) [:active "a"])))))

(deftest released-claim-stays-released
  (let [base {:active {"a" (entry 1 "x" 1)}}
        mine {:active {"a" (entry 2)}}
        theirs {:active {"a" (entry 3 "x" 1 "y" 3)}}]
    (is (= #{"y"} (set (keys (get-in (sync/merge-state base mine theirs) [:active "a" :claims])))))))
