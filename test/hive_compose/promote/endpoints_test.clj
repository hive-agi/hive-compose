(ns hive-compose.promote.endpoints-test
  "Request 4a (F4): the endpoint env of a CONTAINER suite runner, the pure
   law (promote.suite/endpoint-env) and its place in runner-spec; the
   container ports of a compose model (adapter.cli/container-ports)."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-compose.adapter.cli :as cli]
            [hive-compose.promote.suite :as suite]
            [hive-compose.schema :as schema]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def reach
  [{:name "svc-pay-a" :ports [8094 9464]}
   {:name "svc-pay-b" :ports [9292]}
   {:name "webhook-sim" :ports [8080]}
   {:name "worker" :ports []}
   {:name "postgres" :ports [5432]}])

(deftest every-reachable-port-gets-a-variable
  (let [{:keys [env endpoints]} (:ok (suite/endpoint-env reach nil))]
    (is (= {"HIVE_ENDPOINT_SVC_PAY_A" "http://svc-pay-a:8094"
            "HIVE_ENDPOINT_SVC_PAY_A_9464" "http://svc-pay-a:9464"
            "HIVE_ENDPOINT_SVC_PAY_B" "http://svc-pay-b:9292"
            "HIVE_ENDPOINT_WEBHOOK_SIM" "http://webhook-sim:8080"
            "HIVE_ENDPOINT_POSTGRES" "http://postgres:5432"}
           endpoints)
        "first port bare, the others suffixed; a service with no port gets none")
    (is (= endpoints (dissoc env "HIVE_ENDPOINTS")))
    (is (= {"url" "http://svc-pay-a:8094"
            "ports" {"8094" "http://svc-pay-a:8094" "9464" "http://svc-pay-a:9464"}}
           (get (json/read-str (get env "HIVE_ENDPOINTS")) "svc-pay-a")))))

(deftest declared-endpoints-name-their-own-variables
  (let [{:keys [env]} (:ok (suite/endpoint-env reach {"PAY_A_URL" {:service "svc-pay-a"}
                                                      "SIM_URL" {:service "webhook-sim" :path "/__sim"}
                                                      "METRICS" {:service "svc-pay-a" :port 9464 :scheme "https"}
                                                      "DATABASE_HOST" {:service "postgres" :scheme "tcp"}}))]
    (is (= "http://svc-pay-a:8094" (get env "PAY_A_URL")))
    (is (= "http://webhook-sim:8080/__sim" (get env "SIM_URL")))
    (is (= "https://svc-pay-a:9464" (get env "METRICS")))
    (is (= "tcp://postgres:5432" (get env "DATABASE_HOST")))
    (is (= "http://webhook-sim:8080" (get env "HIVE_ENDPOINT_WEBHOOK_SIM")) "the generated ones stay")))

(deftest an-unknown-service-or-port-is-refused
  (let [e (suite/endpoint-env reach {"A" {:service "nope"} "B" {:service "svc-pay-b" :port 1}
                                     "C" {:service "worker"} "D" {:service "postgres"}})]
    (is (= :compose/unknown-endpoint (:error e)))
    (is (= [{:var "A" :service "nope" :problem :unknown-service}
            {:var "B" :service "svc-pay-b" :port 1 :problem :unknown-port}
            {:var "C" :service "worker" :problem :no-port}]
           (:endpoints e)))
    (is (= [9292] (get-in e [:known "svc-pay-b"])))))

(deftest a-name-collision-is-refused-not-overwritten
  (let [e (suite/endpoint-env [{:name "a-b" :ports [1]} {:name "a.b" :ports [2]}] nil)]
    (is (= :compose/endpoint-collision (:error e)))
    (is (= "HIVE_ENDPOINT_A_B" (:var e)))
    (is (= [{:name "a-b" :port 1} {:name "a.b" :port 2}] (:services e))))
  (testing "a suffixed variable colliding with another service's bare one"
    (is (= :compose/endpoint-collision
           (:error (suite/endpoint-env [{:name "x" :ports [80 1]} {:name "x-1" :ports [9]}] nil))))))

(deftest unknown-ports-are-not-guessed
  (testing "the engine cannot tell a service's ports: no variable, a declared :port is trusted"
    (let [{:keys [env]} (:ok (suite/endpoint-env [{:name "api" :ports nil}] {"API" {:service "api" :port 8080}}))]
      (is (= {"API" "http://api:8080"} env)))
    (is (= :compose/unknown-endpoint (:error (suite/endpoint-env [{:name "api" :ports nil}] {"API" {:service "api"}}))))))

(def gen-name (gen/fmap #(apply str %) (gen/vector (gen/elements [\a \b \- \. \_ \1]) 1 4)))

(def gen-reach
  (gen/vector (gen/hash-map :name gen-name :ports (gen/vector (gen/choose 1 6) 0 3)) 0 6))

(defspec generated-endpoints-are-right-or-a-collision-is-named 300
  (prop/for-all [rs gen-reach]
    (let [res (suite/endpoint-env rs nil)
          names (suite/reachable-names rs)]
      (if (r/err? res)
        (and (= :compose/endpoint-collision (:error res))
             (< 1 (count (:services res)))
             (apply = (map (fn [{:keys [name port]}]
                             (let [ps (get names name)]
                               (if (= port (first ps)) (suite/endpoint-var name) (suite/endpoint-var name port))))
                           (:services res))))
        (let [eps (:endpoints (:ok res))]
          (and (= (count eps) (reduce + (map count (vals names))))
               (every? (fn [[n ps]]
                         (and (= (str "http://" n ":" (first ps)) (get eps (suite/endpoint-var n)) )
                              (every? #(= (str "http://" n ":" %) (get eps (suite/endpoint-var n %))) (rest ps))))
                       (filter (comp seq val) names))
               (every? #(re-matches #"HIVE_ENDPOINT_[A-Z0-9_]+" %) (keys eps))))))))

;; ---------------------------------------------------------------------------
;; runner-spec

(def suites
  {"e2e" {:suite/id "e2e" :suite/image "e2e:1"
          :suite/env {"PAY_A_URL" "http://hand:1"}
          :suite/endpoints {"SIM_URL" {:service "webhook-sim"}}}
   "host" {:suite/id "host" :suite/command ["go" "test"]}
   "host-eps" {:suite/id "host-eps" :suite/command ["go" "test"]
               :suite/endpoints {"X" {:service "webhook-sim"}}}})

(defn- spec [sid reachable]
  (suite/runner-spec {:suites suites :run "run1" :state-dir "/tmp/s" :id-source (fn [n] (apply str (repeat (* 2 n) "c")))
                      :wiring-env {"HIVE_ENDPOINT_WEBHOOK_SIM" "wiring-loses"}
                      :reachable reachable}
                     {:suite/id sid :project "app"}))

(deftest a-container-runner-gets-the-endpoint-env
  (let [s (:ok (spec "e2e" reach))]
    (is (= "http://webhook-sim:8080" (get-in s [:env "SIM_URL"])))
    (is (= "http://webhook-sim:8080" (get-in s [:env "HIVE_ENDPOINT_WEBHOOK_SIM"])) "above the wiring")
    (is (= "http://hand:1" (get-in s [:env "PAY_A_URL"])) ":suite/env wins")
    (is (string? (get-in s [:env "HIVE_ENDPOINTS"])))
    (is (= "http://webhook-sim:8080" (get-in s [:endpoints "SIM_URL"])) "the spec shows what was resolved")
    (is (nil? (schema/explain suite/RunnerSpec s))))
  (testing "an unknown declared service refuses the spec, naming suite and project"
    (let [e (spec "e2e" [{:name "other" :ports [1]}])]
      (is (= [:compose/unknown-endpoint "e2e" "app"] [(:error e) (:suite e) (:project e)])))))

(deftest a-host-runner-gets-nothing-new
  (let [s (:ok (spec "host" reach))]
    (is (= ["HIVE_ENDPOINT_WEBHOOK_SIM"] (filter #(re-find #"^HIVE_ENDPOINT" %) (keys (:env s))))
        "only what its wiring set")
    (is (= "wiring-loses" (get-in s [:env "HIVE_ENDPOINT_WEBHOOK_SIM"])) "nothing generated over it")
    (is (nil? (:endpoints s))))
  (is (= :compose/invalid-param (:error (spec "host-eps" reach)))
      "a host command may not declare :suite/endpoints yet"))

(deftest suite-endpoints-schema
  (is (nil? (schema/explain schema/Suite (get suites "e2e"))))
  (is (some? (schema/explain schema/Suite (assoc (get suites "e2e") :suite/endpoints {"1BAD" {:service "s"}}))))
  (is (some? (schema/explain schema/Suite (assoc (get suites "e2e") :suite/endpoints {"OK" {:service "s" :path "x"}})))))

;; ---------------------------------------------------------------------------
;; compose model ports

(deftest container-ports-of-a-config-document
  (is (= {"a" {:image "x" :ports [8090 9464 7000]} "b" {:image "y" :ports [5432]} "c" {:image "z" :ports []}}
         (cli/service-facts
          (json/write-str {"services" {"a" {"image" "x"
                                            "ports" [{"target" 8090 "published" "18090"} "127.0.0.1:1:9464/tcp"]
                                            "expose" ["7000" "8090"]}
                                       "b" {"image" "y" "expose" ["5432-5434"]}
                                       "c" {"image" "z"}}})
          ["a" "b" "c"]))))
