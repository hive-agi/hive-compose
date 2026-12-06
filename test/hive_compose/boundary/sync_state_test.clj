(ns hive-compose.boundary.sync-state-test
  "Two instances on one state file, as during a hot remount: each one's writes
   survive the other's, on the real file."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.boundary.files :as files]
            [hive-dsl.result :as r])
  (:import (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

;; SPDX-License-Identifier: MIT

(defn- temp-path []
  (str (Files/createTempDirectory "hive-compose-sync" (make-array FileAttribute 0)) "/state.edn"))

(defn- instance
  "What build-ctx keeps per instance: the live atom and the synced base, both
   from the file as it is now."
  [path]
  (let [st (merge {:active {} :current nil} (:ok (files/load-state path)))]
    {:state (atom st) :base (atom st)}))

(defn- save! [{:keys [state base]} path]
  (files/sync-state! path base state))

(defn- section [touch claims]
  {:profile {:profile/id "dc/escala"} :started-at 0 :last-touch touch
   :claims (into {} (map (fn [[k seen]] [k {:since 0 :seen seen}])) claims)})

(deftest remount-keeps-the-old-instance-claim
  (let [path (temp-path)
        old (instance path)]
    (swap! (:state old) assoc-in [:active "dc/api"] (section 1 {}))
    (is (r/ok? (save! old path)))
    (let [new (instance path)]
      (testing "the old instance finishes a claim after the new one loaded the file"
        (swap! (:state old) assoc-in [:active "dc/escala"] (section 2 {"ling-1" 2}))
        (is (r/ok? (save! old path))))
      (testing "the new instance writes its own change without dropping the claim"
        (swap! (:state new) assoc-in [:active "dc/api" :last-touch] 3)
        (is (r/ok? (save! new path)))
        (is (= {"ling-1" {:since 0 :seen 2}}
               (get-in @(:state new) [:active "dc/escala" :claims]))
            "the claim reached the new instance's memory")
        (is (= #{"dc/api" "dc/escala"} (set (keys (:active (:ok (files/load-state path))))))))
      (testing "a later write of the old instance keeps the new one's change"
        (is (r/ok? (save! old path)))
        (is (= 3 (get-in (:ok (files/load-state path)) [:active "dc/api" :last-touch]))))
      (testing "a removal by one instance holds"
        (swap! (:state new) update :active dissoc "dc/api")
        (is (r/ok? (save! new path)))
        (is (r/ok? (save! old path)))
        (is (= #{"dc/escala"} (set (keys (:active (:ok (files/load-state path)))))))
        (is (nil? (get-in @(:state old) [:active "dc/api"])))))))

(deftest a-second-writer-saving-no-runs-keeps-the-live-run
  ;; card 20261123154055-78bb6d45: an instance whose live state lost the run
  ;; (a hot remount, a stale ctx) saves `:stacks {}`; only a tombstone removes it
  (let [path (temp-path)
        old (instance path)
        run {:stack/id "shop" :run "shoprun1" :started-at 10 :last-touch 10
             :claims {"ling-1" {:since 10 :seen 10}}}]
    (swap! (:state old) assoc-in [:stacks "shoprun1"] run)
    (is (r/ok? (save! old path)))
    (let [new (instance path)]
      (testing "the second writer saves :stacks {} without a tombstone"
        (swap! (:state new) assoc :stacks {})
        (is (r/ok? (save! new path)))
        (is (= run (get-in (:ok (files/load-state path)) [:stacks "shoprun1"])) "the file keeps the run")
        (is (= run (get-in @(:state new) [:stacks "shoprun1"])) "and the second writer gets it back"))
      (testing "the owner takes it down and buries it; the stale writer cannot revive it"
        (swap! (:state old) #(-> % (update :stacks dissoc "shoprun1")
                                 (assoc :stack-tombstones {"shoprun1" {:at 20 :by "old" :reason :stack-down}})))
        (is (r/ok? (save! old path)))
        (is (r/ok? (save! new path)))
        (is (not (contains? (:stacks (:ok (files/load-state path))) "shoprun1")))
        (is (not (contains? (:stacks @(:state new)) "shoprun1")))
        (is (= "old" (get-in (:ok (files/load-state path)) [:stack-tombstones "shoprun1" :by])))))))

(deftest unreadable-file-is-overwritten
  (let [path (temp-path)
        inst (instance path)]
    (spit path "{:active")
    (swap! (:state inst) assoc-in [:active "dc/api"] (section 1 {}))
    (is (r/ok? (save! inst path)))
    (is (= #{"dc/api"} (set (keys (:active (:ok (files/load-state path)))))))))
