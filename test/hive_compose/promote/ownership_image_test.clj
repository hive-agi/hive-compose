(ns hive-compose.promote.ownership-image-test
  "An image rebuilt since a holder created its container is a recreate (review
   of PR #64, M1): compose's up recreates a running container whose image id
   changed, so the ownership law counts it beside dir, files and env."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-compose.promote.ownership :as own]))

;; SPDX-License-Identifier: MIT

(def holder-profile
  {:profile/id "flow-payment" :profile/dir "/w/dc" :profile/project "dc"
   :profile/files ["docker-compose.yml"] :profile/env {"A" "1"}})

(def mine (assoc holder-profile :profile/id "dc/sisf-payment,envoy"))

(defn- active [services]
  {"flow-payment" {:profile/id "flow-payment" :project "dc" :services (vec services)
                   :profile holder-profile :started-at 0 :last-touch 0
                   :claims {"ling-a" {:since 0 :seen 0}}}})

(defn- call [services images]
  {:active (active services) :self "dc/sisf-payment,envoy" :project "dc" :p mine
   :services services :recreate? false :images images})

(deftest equal-inputs-and-a-rebuilt-image-is-an-image-changed-conflict
  (let [[c & more] (own/conflicts (call ["sisf-payment" "postgres"]
                                        {:running {"sisf-payment" "sha256:old" "postgres" "sha256:pg"}
                                         :current {"sisf-payment" "sha256:new" "postgres" "sha256:pg"}}))]
    (is (empty? more))
    (is (= "flow-payment" (:section c)))
    (is (= ["ling-a"] (:agents c)))
    (is (= :image-changed (:reason c)))
    (is (= {:image [{:service "sisf-payment" :running "sha256:old" :current "sha256:new"}]} (:differs c)))
    (is (re-find #"image of sisf-payment rebuilt since" (own/describe [c])))))

(deftest no-image-read-or-equal-ids-keep-todays-law
  (is (= [] (own/conflicts (call ["sisf-payment"] nil))))
  (is (= [] (own/conflicts (call ["sisf-payment"] {:running {"sisf-payment" "sha256:x"}
                                                    :current {"sisf-payment" "sha256:x"}}))))
  (testing "a service whose current id is unknown adds nothing"
    (is (= [] (own/conflicts (call ["sisf-payment"] {:running {"sisf-payment" "sha256:x"} :current {}}))))))

(deftest a-config-difference-stays-config-differs-and-carries-the-image-too
  (let [[c] (own/conflicts (assoc (call ["sisf-payment"] {:running {"sisf-payment" "sha256:old"}
                                                          :current {"sisf-payment" "sha256:new"}})
                                  :p (assoc mine :profile/env {"A" "2"})))]
    (is (= :config-differs (:reason c)))
    (is (= ["A"] (get-in c [:differs :env])))
    (is (= 1 (count (get-in c [:differs :image]))))))

(def gen-ids (gen/elements ["sha256:1" "sha256:2" "sha256:3"]))

(def gen-case
  (gen/let [held (gen/not-empty (gen/set (gen/elements ["a" "b" "c" "d"])))
            running (gen/map (gen/elements ["a" "b" "c" "d"]) gen-ids)
            current (gen/map (gen/elements ["a" "b" "c" "d"]) gen-ids)]
    {:held (vec (sort held)) :images {:running running :current current}}))

(defspec image-law 300
  (prop/for-all [{:keys [held images]} gen-case]
    (let [found (own/conflicts (call held images))
          changed (for [s held
                        :let [a (get-in images [:running s]) b (get-in images [:current s])]
                        :when (and a b (not= a b))]
                    s)]
      (if (seq changed)
        ;; a differing id on a service another live section holds always conflicts
        (and (= 1 (count found))
             (= :image-changed (:reason (first found)))
             (= (set changed) (set (map :service (get-in (first found) [:differs :image])))))
        ;; equal (or unknown) ids never add a difference
        (= [] found)))))
