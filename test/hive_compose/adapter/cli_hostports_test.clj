(ns hive-compose.adapter.cli-hostports-test
  "The host-port preflight's CLI parsers (friction 20261127233900-75c4a678):
   the bindings a service would publish with the variable that moves each
   port, and who publishes a port now."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [hive-compose.adapter.cli :as cli]
            [hive-compose.promote.hostports :as hostports]))

;; SPDX-License-Identifier: MIT

(def interpolated
  (json/write-str {"services" {"otel" {"ports" [{"host_ip" "127.0.0.1" "published" "4317" "target" 4317}
                                                {"host_ip" "127.0.0.1" "published" "3000" "target" 3000}]}
                               "db" {"ports" [{"published" 5432 "target" 5432}]}}}))

(def raw
  (json/write-str {"services" {"otel" {"ports" [{"published" "${HIVE_OTEL_OTLP_GRPC_PORT:-4317}" "target" 4317}
                                                {"published" "${HIVE_OTEL_GRAFANA_PORT:-3000}" "target" 3000}]}
                               "db" {"ports" [{"published" "5432" "target" 5432}]}}}))

(deftest bindings-name-the-variable-that-moves-each-port
  (is (= {"db" [{:port 5432 :target 5432}]
          "otel" [{:port 4317 :host-ip "127.0.0.1" :target 4317 :override "HIVE_OTEL_OTLP_GRPC_PORT"}
                  {:port 3000 :host-ip "127.0.0.1" :target 3000 :override "HIVE_OTEL_GRAFANA_PORT"}]}
         (cli/host-bindings interpolated raw ["otel" "db"])))
  (is (= [{:port 5432 :target 5432}] (get (cli/host-bindings interpolated nil ["db"]) "db"))
      "without the raw document no variable is named"))

(deftest published-ports-name-their-container
  (is (= {3000 {:holder "h5wa-xtdb-1" :kind :container}
          5432 {:holder "pg-db-1" :kind :container}}
         (cli/published-listeners (str "h5wa-xtdb-1\t127.0.0.1:3000->3000/tcp\n"
                                       "pg-db-1\t0.0.0.0:5432->5432/tcp, :::5432->5432/tcp\n"
                                       "quiet-1\t\n")))))

(deftest the-fun-flores-conflict-is-named-with-its-override
  (let [found (hostports/conflicts [{:instance "fun-otel/otel"
                                     :bindings (cli/host-bindings interpolated raw ["otel"])}]
                                   {3000 {:holder "h5wa-xtdb-1" :kind :container}})]
    (is (= [{:instance "fun-otel/otel" :service "otel" :port 3000 :host-ip "127.0.0.1"
             :holder "h5wa-xtdb-1" :override "HIVE_OTEL_GRAFANA_PORT"}]
           found))
    (is (re-find #"127.0.0.1:3000 .*held by h5wa-xtdb-1; set HIVE_OTEL_GRAFANA_PORT"
                 (:message (hostports/refusal found))))))
