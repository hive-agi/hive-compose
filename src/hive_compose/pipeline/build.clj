(ns hive-compose.pipeline.build
  "`compose build` (card 20261123112858-6f2c31bc): build a section's images
   with the section's EFFECTIVE compose inputs (the caller resolves the
   subject through `ops/effective-subject`: dir, files, env, remembered call
   env, the holder of a target) and under its compose project name, so the
   tags are the ones the project's containers (and a run pinning images by
   id) expect, instead of `<checkout-dir>-<service>`.

   A build creates, recreates and stops no container itself. But compose's
   `up` recreates a running container whose image id changed, so the NEXT
   up (also a claim start or a reaper re-up) of any section holding a
   rebuilt service recreates it with the new image. The answer names those
   sections and their agents (:running-old-image, only services whose id the
   build really changed), and the ownership guard refuses such an up by
   another section unless allow_shared (`pipeline.ownership`). A live
   isolated run that pinned the old id refuses new joins with
   image-changed. An isolated run's own section never builds.

   One build per compose project at a time, across addon remounts (the slot
   map is held by this namespace): a second call while one runs is refused
   with :compose/build-busy naming what runs and since when. The engine call
   runs under :compose/build-timeout-ms (default 30 minutes)."
  (:require [clojure.string :as str]
            [hive-compose.port :as port]
            [hive-compose.promote.build :as build]
            [hive-compose.promote.profile :as profile]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def output-tail-lines
  "How many lines of a failed build's output its answer carries."
  30)

(defonce ^:private slots
  ;; {compose-project {:section :services :since}}: held by the namespace,
  ;; not a ctx, so a remount while a build runs cannot admit a second one
  (atom {}))

(defn- acquire!
  "Take compose project `project`'s build slot for `info`. True when
   acquired, false when another build holds it."
  [project info]
  (let [[old _] (swap-vals! slots (fn [m] (if (contains? m project) m (assoc m project info))))]
    (not (contains? old project))))

(defn- release! [project]
  (swap! slots dissoc project))

(defn running
  "{compose-project {:section :services :since}} of the builds running now."
  []
  @slots)

(defn- now [ctx] ((or (:now ctx) #(System/currentTimeMillis))))

(def ^:private passed-through
  "Errors a build answers as they are: they say what to fix (an unreadable
   secret names its var and reference), a build failure would hide it."
  #{:compose/secret-unresolved :secrets/unknown-backend})

(defn- built-rows
  "[{:service :image :id}] of `selected` (BuildFacts `facts`), ids from the
   engine's answer `ids` ({ref id}); an id the engine did not answer is nil."
  [facts selected ids]
  (vec (for [s selected
             :let [img (get-in facts [s :image])]]
         {:service s :image img :id (get ids img)})))

(defn- ids-of [e refs]
  (let [res (port/-image-ids e refs)]
    (if (r/ok? res) {:ids (:ok res)} {:ids {} :error (select-keys res [:error :stderr :exit])})))

(defn- run-build!
  [ctx p selected facts opts]
  (let [e (:engine ctx)
        project (profile/project p)
        refs (vec (distinct (map #(get-in facts [% :image]) selected)))
        before (:ids (ids-of e refs))
        t0 (now ctx)]
    (r/let-ok [_ (let [res (port/-build! e p selected opts)]
                   (cond
                     (r/ok? res) res
                     (passed-through (:error res)) res
                     :else (r/err :compose/build-failed
                                  (assoc (build/failure project selected res output-tail-lines)
                                         :profile (:profile/id p) :dir (:profile/dir p)))))]
      (let [{after :ids ids-error :error} (ids-of e refs)
            changed (build/changed-services facts selected before after)
            old (build/running-old-image (:active @(:state ctx)) project changed)]
        (r/ok (cond-> {:profile (:profile/id p)
                       :project project
                       :dir (:profile/dir p)
                       :built (built-rows facts selected after)
                       :changed changed
                       :running-old-image old
                       :duration-ms (- (now ctx) t0)}
                ids-error (assoc :image-ids-error ids-error)
                (seq old) (assoc :note (str "these sections run the image as it was before this build. "
                                            "The next up of any of them (also a claim start or a reaper re-up) "
                                            "recreates the rebuilt services with the new image; an up by a "
                                            "section that is not their only holder is refused unless "
                                            "allow_shared=true. A live isolated run that pinned the old image "
                                            "id refuses new joins with image-changed."))))))))

(defn isolated?
  "True when Profile `p` is an isolated run's section (it carries the run
   or its override): such a section never builds."
  [p]
  (boolean (or (:profile/run p) (:profile/override p))))

(defn build!
  "Result of building the images of section `p` (a Profile with the
   effective compose inputs). `opts`: :services (nil: every service of its
   closure that declares `build:`, see `promote.build/select`), :no-cache?,
   :pull?. Answers {:profile :project :dir :built [{:service :image :id}]
   :changed [service] :running-old-image [{:section :agents :services}]
   :duration-ms}; nothing to build is ok with :built [] and a :note."
  [ctx p {:keys [services no-cache? pull?]}]
  (let [e (:engine ctx)
        project (profile/project p)]
    (cond
      (isolated? p)
      (r/err :compose/invalid-param {:param "profile" :profile (:profile/id p)
                                     :hint "an isolated run never builds: build the shared section"})

      (not (satisfies? port/IImageBuilder e))
      (r/err :compose/build-unsupported {:hint "the compose engine in use cannot build images"})

      :else
      (r/let-ok [facts (port/-build-facts e p)
                 selected (build/select facts services)]
        (if (empty? selected)
          (r/ok {:profile (:profile/id p) :project project :dir (:profile/dir p)
                 :built [] :changed [] :running-old-image [] :duration-ms 0
                 :note "nothing to build: no service of this section declares build:"})
          (let [info {:section (:profile/id p) :services selected :since (now ctx)}]
            (if-not (acquire! project info)
              (let [busy (get (running) project)]
                (r/err :compose/build-busy
                       {:project project :running busy
                        :message (str "a build of compose project " project " already runs ("
                                      (:section busy) ": " (str/join ", " (:services busy))
                                      "); builds of one project run one at a time")
                        :hint "call build again when it has finished (status lists running builds)"}))
              (try
                (run-build! ctx p selected facts {:no-cache? (boolean no-cache?) :pull? (boolean pull?)})
                (finally (release! project))))))))))
