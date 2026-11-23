(ns hive-compose.adapter.suite-runner-image-test
  "F2: the container runner answers the image it ran, read by the inspect
   that already checks the image is there (one call, no new docker step)."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.adapter.suite-runner :as sr]
            [hive-compose.port :as port]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def ^:private inspect-json
  (json/write-str {"Id" "sha256:5f2c" "RepoDigests" ["x/sync@sha256:99"] "Created" "2026-11-23T17:22:00Z"
                   "Config" {"Labels" {"org.opencontainers.image.revision" "e2e0abc" "git.sha" "e2e0abc"}}}))

(defn- step [argv] (if (= "sh" (first argv)) (nth argv 5 nil) (second argv)))

(defn- exec-with [image-answer]
  (let [calls (atom [])]
    [calls (fn [argv _]
             (swap! calls conj argv)
             (cond
               (= ["docker" "image" "inspect"] (take 3 argv)) (image-answer)
               (= "start" (step argv)) (r/ok {:exit 0 :stdout "" :stderr ""})
               :else (r/ok {:exit 0 :stdout "" :stderr ""})))]))

(def ^:private spec
  {:runner :container :image "x/sync:local" :name "hive-r1-sync-shop" :network "hive-r1-shop"
   :mounts [] :env {} :test-id "sync/shop" :timeout-ms 5000})

(deftest the-image-facts-come-from-the-presence-check
  (is (= ["docker" "image" "inspect" "--format" "{{json .}}" "x"] (sr/inspect-image-argv "x")))
  (is (= {:image "x/sync:local" :id "sha256:5f2c" :digests ["x/sync@sha256:99"] :created "2026-11-23T17:22:00Z"
          :labels {"git.sha" "e2e0abc" "org.opencontainers.image.revision" "e2e0abc"}}
         (sr/image-facts "x/sync:local" inspect-json)))
  (is (= {:image "i"} (sr/image-facts "i" "not json")) "unreadable: the ref only"))

(deftest a-container-run-answers-its-runner-image
  (let [[calls exec] (exec-with #(r/ok {:exit 0 :stdout inspect-json :stderr ""}))
        res (port/-run! (sr/make-runner {:exec exec :now (constantly 1) :compose/systemd-scope? false}) spec)]
    (is (r/ok? res) (pr-str res))
    (is (= "sha256:5f2c" (get-in res [:ok :runner :id])))
    (is (= "e2e0abc" (get-in res [:ok :runner :labels "git.sha"])))
    (is (= 1 (count (filter #(= ["docker" "image" "inspect"] (take 3 %)) @calls))) "no extra docker call"))
  (testing "a pulled image is inspected once more after the pull"
    (let [n (atom 0)
          [calls exec] (exec-with #(if (= 1 (swap! n inc))
                                     (r/ok {:exit 1 :stdout "" :stderr "No such image"})
                                     (r/ok {:exit 0 :stdout inspect-json :stderr ""})))
          res (port/-run! (sr/make-runner {:exec exec :now (constantly 1) :compose/systemd-scope? false}) spec)]
      (is (some #(= ["docker" "pull" "x/sync:local"] %) @calls))
      (is (= "sha256:5f2c" (get-in res [:ok :runner :id]))))))
