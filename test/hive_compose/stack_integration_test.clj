(ns hive-compose.stack-integration-test
  "A stack run against the real docker daemon: a shared provider, a consumer
   that reaches it by its service name on its view network, labels, and a
   down that leaves no network or container of the run behind."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.adapter.cli :as cli]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.port :as port]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def provider-yml
  "services:
  echo:
    image: busybox:1.36
    command: [\"sh\", \"-c\", \"while true; do echo ok | nc -l -p 7000; done\"]
    healthcheck:
      test: [\"CMD-SHELL\", \"true\"]
      interval: 1s
      retries: 10
")

(def consumer-yml
  "services:
  app:
    image: busybox:1.36
    command: [\"sh\", \"-c\", \"sleep 600\"]
")

(defn- dir-with [prefix yml]
  (let [d (str (java.nio.file.Files/createTempDirectory prefix (make-array java.nio.file.attribute.FileAttribute 0)))]
    (spit (io/file d "compose.yml") yml)
    d))

(deftest ^:integration a-stack-against-docker
  (let [stamp (System/currentTimeMillis)
        pname (str "hcitprov" stamp)
        cname (str "hcitcons" stamp)
        state-dir (str (java.nio.file.Files/createTempDirectory "hc-it-state" (make-array java.nio.file.attribute.FileAttribute 0)))
        engine (cli/make-engine {:compose/stack-dir (str state-dir "/stacks")})
        run-id (str "it" (mod stamp 1000000))
        c {:engine engine
           :settings {:compose/default-ttl-minutes 60
                      :compose/default-idle-action :stop
                      :compose/up-timeout-ms 120000
                      :compose/profiles {}
                      :compose/projects {"prov" {:project/id "prov" :project/dir (dir-with "hc-it-prov" provider-yml)
                                                 :project/name pname
                                                 :project/provides {"echo" {:service "echo" :env {"ECHO_ADDR" "echo:7000"}}}}
                                         "cons" {:project/id "cons" :project/dir (dir-with "hc-it-cons" consumer-yml)
                                                 :project/name cname
                                                 :project/needs {"echo" {}}}}
                      :compose/stacks {"it" {:stack/id "it" :stack/consumers ["cons"]}}}
           :state (atom {:active {} :current nil})
           :now #(System/currentTimeMillis)}]
    (try
      (let [up (stacks/stack-up! c {:stack "it" :run run-id})]
        (is (r/ok? up) (pr-str up))
        (testing "the consumer carries the run labels and sees the provider by its service name"
          (let [rows (:ok (port/-running-labelled engine {"hive.run" run-id}))]
            (is (= #{"app"} (set (map :service rows))))
            (is (every? #(= "it" (get-in % [:labels "hive.stack"])) rows)))
          (is (= [(str "hive-" run-id "-cons")] (map :name (:ok (port/-networks-labelled engine {"hive.run" run-id})))))))
      (let [st (stacks/stack-status c {:run run-id})]
        (is (= "running" (get-in st [:ok :stacks 0 :instances "prov/echo" :services "echo" :state]))))
      (let [down (stacks/stack-down! c {:run run-id})]
        (is (r/ok? down) (pr-str down))
        (is (empty? (:ok (port/-running-labelled engine {"hive.run" run-id}))))
        (is (empty? (:ok (port/-networks-labelled engine {"hive.run" run-id})))))
      (finally
        (port/-down-project! engine {:project (str cname "-" run-id) :all? true})
        (port/-network-rm! engine (str "hive-" run-id "-cons"))
        (port/-down-project! engine {:project pname :all? true})))))

(defn- volumes-yml
  "A compose file of `service` with volume `own`, which compose names, and
   volume `named`, whose `name:` is `nm`."
  [service own named nm]
  (str "services:
  " service ":
    image: busybox:1.36
    command: [\"sh\", \"-c\", \"sleep 600\"]
    volumes: [\"" own ":/own\", \"" named ":/named\"]
volumes:
  " own ": {}
  " named ": {name: " nm "}
"))

(deftest ^:integration a-runs-own-volume-against-docker
  ;; docker's own labels and creation time decide. The provider's named volume
  ;; has the name compose would give it in the provider's own project.
  (let [stamp (System/currentTimeMillis)
        pname (str "hcitvol" stamp)
        cname (str "hcitvolc" stamp)
        state-dir (str (java.nio.file.Files/createTempDirectory "hc-it-state" (make-array java.nio.file.attribute.FileAttribute 0)))
        engine (cli/make-engine {:compose/stack-dir (str state-dir "/stacks")})
        run-id (str "itv" (mod stamp 1000000))
        private (str pname "-cons-" run-id)
        consumer (str cname "-" run-id)
        archive (str pname "_archive")
        inbox (str cname "_inbox")
        own #{(str private "_data") (str consumer "_queue")}
        named #{archive inbox}
        ahead (atom 0)
        volumes #(set (mapcat (fn [cp] (:ok (port/-project-volumes engine cp))) [private consumer]))
        c {:engine engine
           :settings {:compose/default-ttl-minutes 60
                      :compose/up-timeout-ms 120000
                      :compose/profiles {}
                      :compose/projects {"prov" {:project/id "prov" :project/dir (dir-with "hc-it-prov" (volumes-yml "store" "data" "archive" archive))
                                                 :project/name pname
                                                 :project/provides {"store" {:service "store"}}}
                                         "cons" {:project/id "cons" :project/dir (dir-with "hc-it-cons" (volumes-yml "app" "queue" "inbox" inbox))
                                                 :project/name cname
                                                 :project/needs {"store" {:share? false}}}}
                      :compose/stacks {"itv" {:stack/id "itv" :stack/consumers ["cons"]}}}
           :state (atom {:active {} :current nil})
           :now #(+ (System/currentTimeMillis) @ahead)}
        up! #(let [up (stacks/stack-up! c {:stack "itv" :run run-id})] (is (r/ok? up) (pr-str up)))
        down! (fn [opts] (first (:runs (:ok (stacks/stack-down! c (assoc opts :run run-id))))))]
    (try
      (testing "asked, the down removes the volumes this run made, not those with a name of their own"
        (up!)
        (is (= (into own named) (volumes)))
        (let [rep (down! {:volumes? true})]
          (is (= own (set (:removed-volumes rep))))
          (is (= (zipmap named (repeat :not-owned)) (:kept-because rep))))
        (is (= named (volumes))))
      (testing "not asked, they stay, and a later run of the same id does not take them"
        (up!)
        (is (= (into own named) (set (:kept-volumes (down! {})))))
        (let [facts #(update-vals (:ok (port/-volume-facts engine (sort own))) :created-at)
              before (facts)]
          (reset! ahead 5000)
          (up!)
          (is (= before (facts)) "compose reuses them, it does not make them anew")
          (is (= (merge (zipmap named (repeat :not-owned)) (zipmap own (repeat :older-than-run)))
                 (:kept-because (down! {:volumes? true}))))
          (is (= (into own named) (volumes)))))
      (testing "within one second the token tells the runs apart"
        (reset! ahead -600000)
        (up!)
        (is (= (zipmap own (repeat :other-run))
               (select-keys (:kept-because (down! {:volumes? true})) own)))
        (is (= (into own named) (volumes))))
      (finally
        (port/-down-project! engine {:project consumer :all? true})
        (port/-down-project! engine {:project private :all? true})
        (port/-network-rm! engine (str "hive-" run-id "-cons"))
        (port/-remove-volumes! engine (sort (volumes)))))))
