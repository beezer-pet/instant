(ns instant.hard-deletion-sweeper-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [instant.fixtures :refer [with-empty-app]]
   [instant.hard-deletion-sweeper :as hard-deletion-sweeper]
   [instant.jdbc.aurora :as aurora]
   [instant.jdbc.sql :as sql]
   [instant.model.app-oauth-code :as app-oauth-code-model]
   [instant.model.app-oauth-redirect :as app-oauth-redirect-model]
   [instant.model.app-user-magic-code :as app-user-magic-code-model]
   [instant.system-catalog-ops :as system-catalog-ops]))

(defn- create-code! [app-id]
  (:id (app-oauth-code-model/create! {:app-id app-id
                                      :code (random-uuid)
                                      :client-id (random-uuid)
                                      :user-info {"email" "a@b.c"}})))

(defn- create-redirect! [app-id]
  (:id (app-oauth-redirect-model/create! {:app-id app-id
                                          :state (random-uuid)
                                          :cookie (random-uuid)
                                          :redirect-url "https://example.com"
                                          :oauth-client-id (random-uuid)})))

(defn- age!
  "Backdates the entity's creation by that many minutes and returns its id."
  [app-id id minutes]
  (sql/execute! (aurora/conn-pool :write)
                ["UPDATE triples SET created_at = ? WHERE app_id = ?::uuid AND entity_id = ?::uuid"
                 (- (System/currentTimeMillis) (* minutes 60 1000)) app-id id])
  id)

(defn- stored
  "The entities of the app that have triples."
  [app-id]
  (->> (sql/select (aurora/conn-pool :read)
                   ["SELECT DISTINCT entity_id FROM triples WHERE app_id = ?::uuid" app-id])
       (map :entity_id)
       set))

(defn- with-two-apps [f]
  (with-empty-app
    (fn [{app-1 :id}]
      (with-empty-app
        (fn [{app-2 :id}]
          (f app-1 app-2))))))

(deftest expired-oauth-codes-and-redirects-are-swept
  (with-two-apps
    (fn [& app-ids]
      (let [fresh (into {}
                        (for [app-id app-ids]
                          (do
                            (age! app-id (create-code! app-id) 7)
                            (age! app-id (create-redirect! app-id) 12)
                            [app-id #{(create-code! app-id)
                                      (age! app-id (create-code! app-id) 4)
                                      (create-redirect! app-id)
                                      (age! app-id (create-redirect! app-id) 9)}])))]
        (hard-deletion-sweeper/handle-sweep nil)
        (doseq [app-id app-ids]
          (is (= (fresh app-id) (stored app-id))))))))

(deftest an-app-whose-write-fails-does-not-stop-the-next
  (with-two-apps
    (fn [app-1 app-2]
      (let [update-op system-catalog-ops/update-op]
        ;; Each fails in turn: one of the two is the first that is swept
        (doseq [[failing-app-id other-app-id] [[app-1 app-2] [app-2 app-1]]]
          (let [failing-id (age! failing-app-id (create-code! failing-app-id) 7)]
            (age! other-app-id (create-code! other-app-id) 7)
            (with-redefs [system-catalog-ops/update-op
                          (fn [conn {:keys [app-id] :as params} op]
                            (when (= failing-app-id app-id)
                              (throw (ex-info "Write failed" {})))
                            (update-op conn params op))]
              (hard-deletion-sweeper/handle-sweep nil))
            (is (contains? (stored failing-app-id) failing-id))
            (is (empty? (stored other-app-id)))))))))

(deftest a-kind-whose-sweep-fails-does-not-stop-the-others
  (with-empty-app
    (fn [{app-id :id}]
      (let [fail (fn [& _] (throw (ex-info "Sweep failed" {})))]
        (testing "magic codes"
          (age! app-id (create-code! app-id) 7)
          (age! app-id (create-redirect! app-id) 12)
          (with-redefs [app-user-magic-code-model/delete-expired! fail]
            (hard-deletion-sweeper/handle-sweep nil))
          (is (empty? (stored app-id))))
        (testing "OAuth codes"
          (let [code-id (age! app-id (create-code! app-id) 7)]
            (age! app-id (create-redirect! app-id) 12)
            (with-redefs [app-oauth-code-model/delete-expired! fail]
              (hard-deletion-sweeper/handle-sweep nil))
            (is (= #{code-id} (stored app-id)))))))))
