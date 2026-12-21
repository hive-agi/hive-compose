(ns hive-compose.promote.hostports
  "Pure: which host ports a stack would publish that something already holds
   (friction 20261127233900-75c4a678: `plan` admitted fun-flores, then its
   up failed because another section's container published 127.0.0.1:3000,
   the port the otel provider's Grafana takes by default).

   Inputs are read at the boundary through `port/IHostPorts`: the bindings
   each service would publish and who listens on a port now. Listeners are
   reported by port, so the check errs on the side of naming a conflict, and
   the answer says which variable moves the port."
  (:require [clojure.string :as str]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn conflicts
  "[{:instance :service :port :host-ip? :holder :override?}] of `wanted`
   ([{:instance id :bindings {service [Binding]}}]) whose port `listeners`
   ({port {:holder}}) names as held. Sorted by port. Pure."
  [wanted listeners]
  (vec (sort-by (juxt :port :instance :service)
                (for [{:keys [instance bindings]} wanted
                      [svc bs] bindings
                      {:keys [port host-ip override]} bs
                      :let [l (get listeners port)]
                      :when l]
                  (cond-> {:instance instance :service svc :port port :holder (:holder l)}
                    host-ip (assoc :host-ip host-ip)
                    override (assoc :override override))))))

(defn describe
  "One line per conflict: the port, its holder and the variable that moves it."
  [found]
  (str/join "; "
            (for [{:keys [instance service port host-ip holder override]} found]
              (str (when host-ip (str host-ip ":")) port " (" instance " service " service ") is held by " holder
                   (if override
                     (str "; set " override " in the provider project's :project/env to publish it elsewhere")
                     "; the compose file publishes it as a literal: change it there")))))

(defn refusal
  "The :compose/host-port-taken error naming `found`."
  [found]
  (r/err :compose/host-port-taken
         {:conflicts found
          :message (str "host ports this stack would publish are taken: " (describe found))
          :hint "move the port with the named variable, or stop what holds it; nothing was started"}))
