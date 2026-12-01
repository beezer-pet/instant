(ns instant.runtime.routes-test
  (:require
   [clojure.string :as string]
   [clojure.test :refer [deftest is testing]]
   [clojure.walk :as walk]
   [instant.auth.jwt :as jwt]
   [instant.auth.oauth :as oauth]
   [instant.config :as config]
   [instant.core :as core]
   [instant.db.datalog :as d]
   [instant.db.model.attr :as attr-model]
   [instant.db.model.triple :as triples]
   [instant.db.permissioned-transaction :as permissioned-tx]
   [instant.email-router :as email-router]
   [instant.fixtures :refer [random-email with-empty-app]]
   [instant.flags :as flags]
   [instant.isn :as isn]
   [instant.jdbc.aurora :as aurora]
   [instant.jdbc.sql :as sql]
   [instant.model.app :as app-model]
   [instant.model.app-authorized-redirect-origin :as app-authorized-redirect-origin-model]
   [instant.model.app-email-template :as app-email-template-model]
   [instant.model.app-email-verification :as app-email-verification]
   [instant.model.app-oauth-client :as app-oauth-client-model]
   [instant.model.app-oauth-redirect :as app-oauth-redirect-model]
   [instant.model.app-oauth-service-provider :as provider-model]
   [instant.model.app-user :as app-user-model]
   [instant.model.app-user-refresh-token :as refresh-token-model]
   [instant.model.rule :as rule-model]
   [instant.model.shared-oauth-client :refer [shared-credentials-user-limit]]
   [instant.postmark :as postmark]
   [instant.reactive.ephemeral :as eph]
   [instant.reactive.store :as rs]
   [instant.runtime.magic-code-auth :as magic-code-auth]
   [instant.runtime.routes :as route]
   [instant.system-catalog :as system-catalog]
   [instant.util.coll :as coll]
   [instant.util.crypt :as crypt-util]
   [instant.util.exception :as ex]
   [instant.util.json :refer [->json <-json]]
   [instant.util.test :as test-util]
   [instant.util.tracer :as tracer]
   [instant.webhook-sender :as webhook-sender])
  (:import
   (clojure.lang ExceptionInfo)
   (com.auth0.jwt JWT)
   (com.auth0.jwt.algorithms Algorithm)
   (java.io ByteArrayInputStream)
   (java.net URLDecoder)
   (java.util Base64)))

(defn request [opts]
  (with-redefs [tracer/*silence-exceptions?* (atom true)]
    (let [req (merge-with merge
                          {:headers {"content-type" "application/json"}
                           :request-method (:method opts)
                           :uri (:url opts)}
                          (-> opts
                              (coll/update-when :body (fn [body]
                                                        (ByteArrayInputStream. (.getBytes ^String (->json body) "UTF-8"))))))
          resp (-> ((core/handler) req)
                   (update :body (fn [body]
                                   (<-json body true))))]
      (if (not= 200 (:status resp))
        (throw (ex-info (str "status " (:status resp)) resp))
        resp))))

(defn send-code-runtime [app body]
  (let [letter (atom nil)]
    (with-redefs [postmark/send-structured! #(reset! letter %)]
      (request {:method :post
                :url    "/runtime/auth/send_magic_code"
                :body   (assoc body
                               :app-id (:id app))}))
    (re-find #"\d+" (-> @letter :subject))))

(defn post-code-admin [app body]
  (-> (request {:method :post
                :url     "/admin/magic_code"
                :headers {"app-id"        (:id app)
                          "authorization" (str "Bearer " (:admin-token app))}
                :body    body})
      :body
      :code))

(defn send-code-admin [app body]
  (let [letter (atom nil)]
    (with-redefs [postmark/send-structured! #(reset! letter %)]
      (let [resp (request {:method  :post
                           :url     "/admin/send_magic_code"
                           :headers {"app-id"        (:id app)
                                     "authorization" (str "Bearer " (:admin-token app))}
                           :body    body})
            code-email (re-find #"\d+" (-> @letter :subject))
            code-resp  (-> resp :body :code)]
        (is (= code-email code-resp))
        code-email))))

(defn verify-code-runtime [app body]
  (-> (request {:method :post
                :url    "/runtime/auth/verify_magic_code"
                :body   (assoc body
                               :app-id (:id app))})
      :body
      :user))

(defn verify-code-admin [app body]
  (-> (request {:method :post
                :url     "/admin/verify_magic_code"
                :headers {"app-id"        (:id app)
                          "authorization" (str "Bearer " (:admin-token app))}
                :body    body})
      :body
      :user))

(defn sign-in-guest-runtime
  ([app] (sign-in-guest-runtime app {}))
  ([app body]
   (-> (request {:method :post
                 :url    "/runtime/auth/sign_in_guest"
                 :body   (assoc body :app-id (:id app))})
       :body
       :user)))

(defn sign-in-guest-admin
  ([app] (sign-in-guest-admin app {}))
  ([app body]
   (-> (request {:method  :post
                 :url     "/admin/sign_in_guest"
                 :headers {"app-id"        (:id app)
                           "authorization" (str "Bearer " (:admin-token app))}
                 :body    body})
       :body
       :user)))

(deftest magic-codes-test
  (test-util/test-matrix
   [[send-code verify-code]
    [[send-code-runtime verify-code-runtime]
     [post-code-admin   verify-code-admin]
     [send-code-admin   verify-code-admin]]]
   (with-empty-app
     (fn [{app-id :id :as app}]
       (testing "auth for new user"
         (let [other (send-code app {:email "d@e.f"})
               code  (send-code app {:email "a@b.c"})
               code2 (send-code app {:email "a@b.c"})]

           (testing "can generate two codes"
             (is (not= code code2)))

           (testing "can't use different code"
             (is (thrown-with-msg? ExceptionInfo #"status 400" (verify-code app {:email "a@b.c" :code "000000"}))))

           (testing "can't use different email"
             (is (thrown-with-msg? ExceptionInfo #"status 400" (verify-code app {:email "wrong-email" :code code2}))))

           (testing "can't use a code once a later one is generated"
             (is (thrown-with-msg? ExceptionInfo #"status 400" (verify-code app {:email "a@b.c" :code code}))))

           (testing "happy path"
             (let [user (verify-code app {:email "a@b.c" :code code2})]
               (is (= (str app-id) (:app_id user)))
               (is (= "a@b.c" (:email user)))
               (is (some? (:refresh_token user)))))

           (testing "can't reuse code"
             (is (thrown-with-msg? ExceptionInfo #"status 400" (verify-code app {:email "a@b.c" :code code2}))))

           (testing "can use the code of another email"
             (is (= "d@e.f" (:email (verify-code app {:email "d@e.f" :code other})))))

           (testing "auth for existing user"
             (let [code3 (send-code app {:email "a@b.c"})
                   _     (is (not= code code3))
                   _     (is (not= code2 code3))
                   user  (verify-code app {:email "a@b.c" :code code3})]
               (is (= (str app-id) (:app_id user)))
               (is (= "a@b.c" (:email user)))
               (is (some? (:refresh_token user)))))))))))

(deftest default-magic-code-body-renders-app-title
  (let [body (magic-code-auth/default-body
              {:user_email "a@b.c"
               :code       "123456"
               :app_title  "MyApp"
               :expiration "10 minutes"})]
    (is (re-find #"MyApp" body))
    (is (re-find #"123456" body))
    (is (re-find #"10 minutes" body))))

(defn- create-email-sender! [{:keys [email]}]
  (sql/execute-one!
   (aurora/conn-pool :write)
   ["INSERT INTO app_email_senders
      (id, postmark_id, email, name)
      VALUES (?::uuid, ?, ?, ?)
      RETURNING *"
    (random-uuid) 123456 email "Custom Sender"]))

(defn- create-magic-code-template! [{:keys [app-id sender-id]}]
  (app-email-template-model/put! {:app-id app-id
                                  :sender-id sender-id
                                  :email-type "magic-code"
                                  :name "Custom Sender"
                                  :subject "{code} is your code"
                                  :body "Your code is {code}"}))

(deftest magic-code-custom-sender-requires-instant-verification
  (with-empty-app
    (fn [app]
      (let [custom-email (random-email)
            sender (create-email-sender! {:user-id (:creator_id app)
                                          :email custom-email})]
        (create-magic-code-template! {:app-id (:id app)
                                      :sender-id (:id sender)})

        (testing "unverified custom sender falls back to the default sender"
          (app-email-verification/put! {:app-id (:id app)
                                        :sender-id (:id sender)
                                        :verified false})
          (let [letter (atom nil)]
            (with-redefs [magic-code-auth/check-send-rate-limit! (constantly nil)
                          postmark/send-structured! #(reset! letter %)]
              (magic-code-auth/send! {:app-id (:id app)
                                      :email "recipient@example.com"}))
            (is (= (:email (config/app-email-sender))
                   (get-in @letter [:from :email])))))

        (testing "verified custom sender is used"
          (app-email-verification/mark-verified! {:id (:id (app-email-verification/get-by-app-and-sender
                                                            (:id app)
                                                            (:id sender)))
                                                  :app-id (:id app)})
          (let [letter (atom nil)]
            (with-redefs [magic-code-auth/check-send-rate-limit! (constantly nil)
                          postmark/send-structured! #(reset! letter %)]
              (magic-code-auth/send! {:app-id (:id app)
                                      :email "recipient@example.com"}))
            (is (= custom-email
                   (get-in @letter [:from :email])))))))))

(deftest magic-code-invalid-sender-fallback-failure-suppressed-for-test-user
  (with-empty-app
    (fn [{app-id :id}]
      (let [email "test@example.com"
            calls (atom 0)
            ;; First send fails with an invalid-sender error (triggers the
            ;; default-sender fallback); the fallback send then also fails.
            fake-send (fn [_req]
                        (if (= 1 (swap! calls inc))
                          (throw (ex-info "invalid sender" {:body {:ErrorCode 400}}))
                          (ex/throw-email-send-failed! "fallback boom" {:recipient email})))]
        (app-model/create-test-user! {:app-id app-id
                                      :email email
                                      :code "424242"})
        (testing "a test user's failing fallback send is swallowed, not thrown"
          (with-redefs [magic-code-auth/check-send-rate-limit! (constantly nil)
                        email-router/send-structured! fake-send]
            (let [res (magic-code-auth/send! {:app-id app-id :email email})]
              ;; fallback was attempted, and the failure didn't propagate
              (is (= 2 @calls))
              (is (false? (:sent-email res))))))))))

(defn update-created-at [app-id code created-at]
  (sql/execute!
   (aurora/conn-pool :write)
   (sql/format
    "UPDATE
       triples
     SET
       created_at = ?created-at
     WHERE
       app_id = ?app-id
     AND entity_id = (
       SELECT
         entity_id
       FROM
         triples
       WHERE
         app_id = ?app-id
         AND value = ?code-hash::jsonb
     )"
    {"?created-at" created-at
     "?app-id"     app-id
     "?code-hash"  (-> code
                       crypt-util/str->sha256
                       crypt-util/bytes->hex-string
                       ->json)})))

(deftest magic-codes-expire-test
  (test-util/test-matrix
   [[send-code verify-code]
    [[send-code-runtime verify-code-runtime]
     [post-code-admin   verify-code-admin]
     [send-code-admin   verify-code-admin]]]
   (with-empty-app
     (fn [{app-id :id :as app}]
       (let [code    (send-code app {:email "a@b.c"})
             refusal (fn [code]
                       (try
                         (verify-code app {:email "a@b.c" :code code})
                         (catch ExceptionInfo e
                           (->> (-> (ex-data e)
                                    (select-keys [:status :body])
                                    (update :body dissoc :trace-id))
                                (walk/postwalk-replace {code :code})))))]
         (update-created-at app-id code (- (System/currentTimeMillis) (* 25 60 60 1000)))
         (is (= 400 (:status (refusal "wrong"))))
         (is (= (refusal "wrong") (refusal code))))

       (let [code (send-code app {:email "a@b.c"})]
         (update-created-at app-id code (- (System/currentTimeMillis) (* 23 60 60 1000)))
         (is (= "a@b.c" (:email (verify-code app {:email "a@b.c" :code code})))))))
   (testing "with custom expiry"
     (with-empty-app
       (fn [{app-id :id :as app}]
         (app-model/update-magic-code-expiration! {:id app-id :magic-code-expiry-minutes 10})
         (let [code (send-code app {:email "a@b.c"})]
           (update-created-at app-id code (- (System/currentTimeMillis) (* 11 60 1000)))
           (is (thrown-with-msg? ExceptionInfo #"status 400" (verify-code app {:email "a@b.c" :code code}))))

         (let [code (send-code app {:email "a@b.c"})]
           (update-created-at app-id code (- (System/currentTimeMillis) (* 8 60 1000)))
           (is (= "a@b.c" (:email (verify-code app {:email "a@b.c" :code code}))))))))))

(deftest static-test-users-test
  (with-empty-app
    (fn [{app-id :id :as app}]
      (testing "test user can sign in with static code"
        (app-model/create-test-user! {:app-id app-id
                                      :email "test@example.com"
                                      :code "424242"})
        (let [user (verify-code-runtime app {:email "test@example.com"
                                             :code "424242"})]
          (is (= "test@example.com" (:email user)))))

      (testing "wrong code is rejected"
        (is (thrown-with-msg?
             ExceptionInfo
             #"status 400"
             (verify-code-runtime app {:email "test@example.com"
                                       :code "000000"}))))

      (testing "regular magic code still works for test user"
        (let [code (send-code-runtime app {:email "test@example.com"})]
          (is (= "test@example.com"
                 (:email (verify-code-runtime app {:email "test@example.com"
                                                   :code code}))))))

      (testing "after deleting test user, static code no longer works"
        (let [test-user (first (app-model/get-test-users {:app-id app-id}))]
          (app-model/delete-test-user! {:app-id app-id :id (:id test-user)}))
        (is (thrown-with-msg?
             ExceptionInfo
             #"status 400"
             (verify-code-runtime app {:email "test@example.com"
                                       :code "424242"})))))))

(deftest magic-codes-rate-limit-test
  (with-empty-app
    (fn [app]
      (binding [flags/*flag-overrides* {:magic-code-rate-limit-per-hour 1}]
        (let [hz (delay (eph/init-hz :test
                                     (rs/init)
                                     (let [id (+ 100000 (rand-int 900000))]
                                       {:instance-name (str "test-instance-" id)
                                        :cluster-name  (str "test-cluster-" id)})))]
          (try
            (with-redefs [postmark/send-structured! (constantly nil)
                          eph/hz hz]

              (testing "first request succeeds"
                (is (= 200 (:status (request {:method :post
                                              :url "/runtime/auth/send_magic_code"
                                              :body {:app-id (:id app)
                                                     :email "a@b.c"}})))))
              (testing "second request is rate limited"
                (is (thrown-with-msg? ExceptionInfo #"status 429"
                                      (request {:method :post
                                                :url "/runtime/auth/send_magic_code"
                                                :body {:app-id (:id app)
                                                       :email "a@b.c"}}))))
              (testing "different email is not rate limited"
                (is (= 200 (:status (request {:method :post
                                              :url "/runtime/auth/send_magic_code"
                                              :body {:app-id (:id app)
                                                     :email "different@b.c"}}))))))
            (finally
              (eph/shutdown-hz hz))))))))

(deftest guest-test
  (test-util/test-matrix
   [sign-in-guest [sign-in-guest-runtime
                   sign-in-guest-admin]
    send-code     [send-code-runtime]
    verify-code   [verify-code-runtime
                   verify-code-admin]]
   (with-empty-app
     (fn [{app-id :id :as app}]
       (let [guest  (sign-in-guest app)
             _      (is (= "guest" (:type guest)))
             _      (is (:isGuest guest))
             _      (is (= nil (:email guest)))
             _      (is (some? (:refresh_token guest)))

             ;; token is valid, can be used for auth
             guest-verified (-> (request {:method :post
                                          :url    "/runtime/auth/verify_refresh_token"
                                          :body   {:app-id app-id
                                                   :refresh-token (:refresh_token guest)}})
                                :body
                                :user)

             _      (is (= guest guest-verified))

             ;; guest converts to user
             code   (send-code app {:email "1@b.c"})
             user   (verify-code app {:email         "1@b.c"
                                      :code          code
                                      :refresh-token (:refresh_token guest)})
             _      (is (not (:isGuest user)))
             _      (is (= (:id guest) (:id user)))
             _      (is (= "user" (:type user)))
             _      (is (= "1@b.c" (:email user)))

             ;; can't convert guest to existing user
             guest2 (sign-in-guest app)
             _ (is (:isGuest guest2))
             code2  (send-code app {:email "1@b.c"})
             user2  (verify-code app {:email         "1@b.c"
                                      :code          code2
                                      :refresh-token (:refresh_token guest2)})
             _ (is (not (:isGuest user2)))
             _ (is (not= (:id guest2) (:id user2)))
             _ (testing "we link the guest user to the real user"
                 (is (= (parse-uuid (:id user2))
                        (-> (triples/fetch (aurora/conn-pool :read)
                                           app-id
                                           [[:= :entity_id (parse-uuid (:id guest2))]
                                            [:= :attr_id (:id system-catalog/$users-linked-primary-user)]])
                            first
                            :triple
                            last))))

             code3 (send-code app {:email "1@b.c"})
             user3 (verify-code app {:email "1@b.c"
                                     :code code3
                                     :refresh-token (:refresh_token user2)})
             _ (testing "we ignore the refresh token if it's not a guest account"
                 (is (empty? (triples/fetch (aurora/conn-pool :read)
                                            app-id
                                            [[:= :entity_id (parse-uuid (:id user3))]
                                             [:= :attr_id (:id system-catalog/$users-linked-primary-user)]]))))])))))

(defn verify-refresh-token-req [app-id refresh-token]
  (request {:method :post
            :url    "/runtime/auth/verify_refresh_token"
            :body   {:app-id app-id
                     :refresh-token refresh-token}}))

(deftest verify-refresh-token-reactive-cache-test
  (with-empty-app
    (fn [{app-id :id :as app}]
      (with-redefs [flags/use-reactive-cache-for-verify-token?
                    (fn [aid] (= aid app-id))
                    rs/store (rs/init)]
        (let [code  (send-code-runtime app {:email "a@b.c"})
              user  (verify-code-runtime app {:email "a@b.c" :code code})
              token (:refresh_token user)]

          (testing "happy path returns the user with the same refresh_token"
            (let [verified (-> (verify-refresh-token-req app-id token) :body :user)]
              (is (= (:id user) (:id verified)))
              (is (= "a@b.c" (:email verified)))
              (is (= token (:refresh_token verified)))))

          (testing "repeated calls hit the cache and stay correct"
            (dotimes [_ 5]
              (let [verified (-> (verify-refresh-token-req app-id token) :body :user)]
                (is (= (:id user) (:id verified))))))

          (testing "unknown refresh-token errors"
            (is (thrown-with-msg? ExceptionInfo #"status 400"
                                  (verify-refresh-token-req app-id (str (random-uuid))))))

          (testing "after signout the token no longer verifies"
            (request {:method :post
                      :url    "/runtime/signout"
                      :body   {:app_id app-id :refresh_token token}})
            ;; Simulate the invalidator: the WAL delete on
            ;; $userRefreshTokens would normally fire
            ;; `mark-stale-topics!` with the topics that
            ;; `topics-for-triple-delete` produces. With no invalidator
            ;; running, do it ourselves — modelling the delete of the
            ;; `hashedToken` triple, which is the attr the cached query
            ;; subscribes to. tx-id/isn use Long/MAX_VALUE so we win
            ;; against whatever tx-id the cached entry was stamped with.
            (let [hashed-token-attr (system-catalog/get-attr-id
                                     "$userRefreshTokens" "hashedToken")
                  topic [#{:ea :eav :av :ave}
                         #{(random-uuid)}
                         #{hashed-token-attr}
                         #{(refresh-token-model/hash-token token)}]]
              (rs/mark-stale-topics! rs/store
                                     app-id
                                     Long/MAX_VALUE
                                     (isn/test-isn Long/MAX_VALUE)
                                     #{topic}
                                     {}))
            (is (thrown-with-msg? ExceptionInfo #"status 400"
                                  (verify-refresh-token-req app-id token)))))))))

(deftest upsert-oauth-link!
  (with-empty-app
    (fn [app]
      (let [provider (provider-model/create! {:app-id (:id app)
                                              :provider-name "clerk"})]

        (let [sub "sub"]
          (testing "verified email creates a user with same email"
            (let [link (route/upsert-oauth-link! {:email "test@example.com"
                                                  :sub sub
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)})
                  user (app-user-model/get-by-id {:id (:user_id link)
                                                  :app-id (:id app)})]
              (is (= (:email user) "test@example.com"))
              (is (= (:sub link) sub))))

          (testing "sign in with same sub produces same user"
            (let [link (route/upsert-oauth-link! {:email "test@example.com"
                                                  :sub sub
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)})
                  user (app-user-model/get-by-id {:id (:user_id link)
                                                  :app-id (:id app)})]
              (is (= (:email user) "test@example.com"))
              (is (= (:sub link) sub))))

          (testing "sign in with same sub produces same user even if email is not provided"
            (let [link (route/upsert-oauth-link! {:email nil
                                                  :sub sub
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)})
                  user (app-user-model/get-by-id {:id (:user_id link)
                                                  :app-id (:id app)})]
              (is (= (:email user) "test@example.com"))
              (is (= (:sub link) sub)))))

        (let [sub "sub2"]
          (testing "sign in without email creates user"
            (let [link (route/upsert-oauth-link! {:email nil
                                                  :sub sub
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)})
                  user (app-user-model/get-by-id {:id (:user_id link)
                                                  :app-id (:id app)})]
              (is (= (:email user) nil))
              (is (= "user" (:type user)))
              (is (= (:sub link) sub))))

          (testing "sign in with email later updates email"
            (let [link (route/upsert-oauth-link! {:email "test2@example.com"
                                                  :sub sub
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)})
                  user (app-user-model/get-by-id {:id (:user_id link)
                                                  :app-id (:id app)})]
              (is (= (:email user) "test2@example.com"))
              (is (= "user" (:type user)))
              (is (= (:sub link) sub)))))))))

(deftest upsert-oauth-link-disambiguates-with-email
  (with-empty-app
    (fn [app]
      ;; Apple OAuth lets you provide "relay" emails:
      ;; these are anonymous emails that forward to the user's real email.

      ;; This opens up a potential problem.

      ;; Consider the following scenario:
      ;; (1) User signs in with magic code: stopa@instantdb.com
      ;; (2) User signs in with with Apple, private relay on: foo@privaterelay.appleid.com

      ;; At this point we'll have _2_ separate users.

      ;; Now
      ;; (3) The user signs in with Apple, private relay off: stopa@instantdb.com.

      ;; Which user should we link this 3rd sign up too? It matches _both_ the
      ;; existing email user, and the existing Apple Oauth link.

      ;; Currently, we choose the existing email user.
      ;; This means that the user with the private relay email will get stranded.
      ;; However, in the worst case scenario, they can be recovered manually.
      (let [provider (provider-model/create! {:app-id (:id app)
                                              :provider-name "apple"})
            email "stopa@instantdb.com"
            sub "apple-sub"

            email-user (app-user-model/create! {:app-id (:id app)
                                                :email email
                                                :type "user"})

            anon-link (route/upsert-oauth-link! {:email "abcd1234@privaterelay.appleid.com"
                                                 :sub sub
                                                 :app-id (:id app)
                                                 :provider-id (:id provider)})

            revealed-link (route/upsert-oauth-link! {:email email
                                                     :sub sub
                                                     :app-id (:id app)
                                                     :provider-id (:id provider)})]
        (is email-user)
        (is anon-link)
        (is (not= (:id email-user) (:user_id anon-link)))
        (is (= (:id email-user) (:user_id revealed-link)))))))

;; -----
;; Extra fields on signup

(defn verify-code-body-runtime [app body]
  (-> (request {:method :post
                :url    "/runtime/auth/verify_magic_code"
                :body   (assoc body :app-id (:id app))})
      :body))

(defn verify-code-body-admin [app body]
  (-> (request {:method :post
                :url     "/admin/verify_magic_code"
                :headers {"app-id"        (:id app)
                          "authorization" (str "Bearer " (:admin-token app))}
                :body    body})
      :body))

(deftest extra-fields-magic-code-test
  (test-util/test-matrix
   [[send-code verify-body]
    [[send-code-runtime verify-code-body-runtime]
     [post-code-admin   verify-code-body-admin]]]
   (with-empty-app
     (fn [{app-id :id :as app}]
       ;; Add custom attrs to $users
       (test-util/make-attrs app-id
                             [[:$users/username :unique? :index?]
                              [:$users/displayName]])
       (rule-model/put! {:app-id app-id
                         :code {"$users" {"allow" {"create" "true"}}}})

       (testing "new user with extra-fields"
         (let [code (send-code app {:email "new@test.com"})
               body (verify-body app {:email "new@test.com"
                                      :code code
                                      :extra-fields {"username" "cool_user"
                                                     "displayName" "Cool User"}})
               user (app-user-model/get-by-email {:app-id app-id
                                                  :email "new@test.com"})]
           (is (true? (:created body)))
           (is (= "new@test.com" (-> body :user :email)))
           (is (= "cool_user" (:username user)))
           (is (= "Cool User" (:displayName user)))))

       (testing "existing user ignores extra-fields"
         (let [code (send-code app {:email "new@test.com"})
               body (verify-body app {:email "new@test.com"
                                      :code code
                                      :extra-fields {"username" "different_name"
                                                     "displayName" "Different"}})
               user (app-user-model/get-by-email {:app-id app-id
                                                  :email "new@test.com"})]
           (is (false? (:created body)))
           (is (= "cool_user" (:username user)))
           (is (= "Cool User" (:displayName user)))))

       (testing "without extra-fields (backwards compat)"
         (let [code (send-code app {:email "compat@test.com"})
               body (verify-body app {:email "compat@test.com"
                                      :code code})]
           (is (true? (:created body)))
           (is (= "compat@test.com" (-> body :user :email)))))

       (testing "unknown keys rejected"
         (let [code (send-code app {:email "bad@test.com"})]
           (is (thrown-with-msg?
                ExceptionInfo #"status 400"
                (verify-body app {:email "bad@test.com"
                                  :code code
                                  :extra-fields {"nonexistent" "value"}})))))

       (testing "system fields rejected"
         (let [code (send-code app {:email "sys@test.com"})]
           (is (thrown-with-msg?
                ExceptionInfo #"status 400"
                (verify-body app {:email "sys@test.com"
                                  :code code
                                  :extra-fields {"email" "evil@test.com"}})))))

       ;; new@test.com was created in the "new user with extra-fields" test above
       (testing "returning user with invalid extra-fields still signs in"
         (let [code (send-code app {:email "new@test.com"})
               body (verify-body app {:email "new@test.com"
                                      :code code
                                      :extra-fields {"nonexistent" "value"}})]
           (is (false? (:created body)))
           (is (= "new@test.com" (-> body :user :email)))))))))

(deftest extra-fields-guest-upgrade-test
  (test-util/test-matrix
   [sign-in-guest [sign-in-guest-runtime
                   sign-in-guest-admin]
    send-code     [send-code-runtime]
    verify-body   [verify-code-body-runtime
                   verify-code-body-admin]]
   (with-empty-app
     (fn [{app-id :id :as app}]
       (test-util/make-attrs app-id
                             [[:$users/username]])
       (rule-model/put! {:app-id app-id
                         :code {"$users" {"allow" {"create" "true"}}}})

       (let [guest (sign-in-guest app {:extra-fields {"username" "guest_user"}})
             _     (is (= "guest" (:type guest)))
             _     (is (= "guest_user" (:username guest)))
             code  (send-code app {:email "guest@test.com"})
             body  (verify-body app {:email "guest@test.com"
                                     :code code
                                     :refresh-token (:refresh_token guest)
                                     :extra-fields {"username" "upgraded_user"}})
             user  (app-user-model/get-by-email {:app-id app-id
                                                 :email "guest@test.com"})]
         (is (true? (:created body)))
         (is (= (:id guest) (-> body :user :id)))
         (is (= "upgraded_user" (:username user))))))))

(deftest extra-fields-oauth-test
  (with-empty-app
    (fn [{app-id :id}]
      (test-util/make-attrs app-id
                            [[:$users/username]
                             [:$users/displayName]])
      (rule-model/put! {:app-id app-id
                        :code {"$users" {"allow" {"create" "true"}}}})

      (let [provider (provider-model/create! {:app-id app-id
                                              :provider-name "clerk"})]

        (testing "new user with extra-fields via oauth"
          (let [result (route/upsert-oauth-link! {:email "oauth@test.com"
                                                  :sub "oauth-sub-1"
                                                  :app-id app-id
                                                  :provider-id (:id provider)
                                                  :extra-fields {"username" "oauth_user"
                                                                 "displayName" "OAuth User"}})
                user   (app-user-model/get-by-id {:id (:user_id result)
                                                  :app-id app-id})]
            (is (true? (:created result)))
            (is (= "oauth_user" (:username user)))
            (is (= "OAuth User" (:displayName user)))))

        (testing "existing oauth user ignores extra-fields"
          (let [result (route/upsert-oauth-link! {:email "oauth@test.com"
                                                  :sub "oauth-sub-1"
                                                  :app-id app-id
                                                  :provider-id (:id provider)
                                                  :extra-fields {"username" "different_name"}})
                user   (app-user-model/get-by-id {:id (:user_id result)
                                                  :app-id app-id})]
            (is (false? (:created result)))
            (is (= "oauth_user" (:username user)))))))))

(deftest extra-fields-admin-refresh-tokens-test
  (with-empty-app
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/username]])

      (testing "new user with extra-fields via admin refresh-tokens"
        (let [resp (request {:method :post
                             :url "/admin/refresh_tokens"
                             :headers {"app-id" app-id
                                       "authorization" (str "Bearer " (:admin-token app))}
                             :body {:email "admin@test.com"
                                    :extra-fields {"username" "admin_user"}}})
              body (:body resp)
              user (app-user-model/get-by-email {:app-id app-id
                                                 :email "admin@test.com"})]
          (is (true? (:created body)))
          (is (= "admin_user" (:username user)))))

      (testing "existing user ignores extra-fields"
        (let [resp (request {:method :post
                             :url "/admin/refresh_tokens"
                             :headers {"app-id" app-id
                                       "authorization" (str "Bearer " (:admin-token app))}
                             :body {:email "admin@test.com"
                                    :extra-fields {"username" "different"}}})
              body (:body resp)
              user (app-user-model/get-by-email {:app-id app-id
                                                 :email "admin@test.com"})]
          (is (false? (:created body)))
          (is (= "admin_user" (:username user))))))))

;; -----
;; $users create permissions

(deftest users-create-rule-validation-test
  (testing "can save a $users create rule (no validation errors)"
    (is (empty? (rule-model/validation-errors
                 {"$users" {"allow" {"create" "true"}}}))))

  (testing "can still not save a $users delete rule"
    (is (seq (rule-model/validation-errors
              {"$users" {"allow" {"delete" "true"}}})))))

(deftest users-create-rule-magic-code-test
  (test-util/test-matrix
   [[send-code verify-body]
    [[send-code-runtime verify-code-body-runtime]]]
   (with-empty-app
     (fn [{app-id :id :as app}]
       (test-util/make-attrs app-id
                             [[:$users/username]])

       (testing "create rule blocks signup"
         (rule-model/put! {:app-id app-id
                           :code {"$users" {"allow" {"create" "false"}}}})
         (let [code (send-code app {:email "blocked@test.com"})]
           (is (thrown-with-msg?
                ExceptionInfo #"status 400"
                (verify-body app {:email "blocked@test.com"
                                  :code code})))
           ;; Magic code should not be consumed on permission failure
           ;; so we can retry with the same code after fixing rules
           (rule-model/put! {:app-id app-id
                             :code {"$users" {"allow" {"create" "true"}}}})
           (let [body (verify-body app {:email "blocked@test.com"
                                        :code code})]
             (is (true? (:created body)))
             (is (= "blocked@test.com" (-> body :user :email))))))

       (testing "create rule can restrict by email domain"
         (rule-model/put! {:app-id app-id
                           :code {"$users" {"allow" {"create" "data.email.endsWith('@allowed.com')"}}}})
         (let [code (send-code app {:email "nope@blocked.com"})]
           (is (thrown-with-msg?
                ExceptionInfo #"status 400"
                (verify-body app {:email "nope@blocked.com"
                                  :code code}))))
         (let [code (send-code app {:email "yes@allowed.com"})
               body (verify-body app {:email "yes@allowed.com"
                                      :code code})]
           (is (true? (:created body)))))

       (testing "create rule can validate extra-fields values"
         (rule-model/put! {:app-id app-id
                           :code {"$users" {"allow" {"create" "data.username == null || data.username.size() >= 3"}}}})
         (let [code (send-code app {:email "nofield@test.com"})]
           (is (thrown-with-msg?
                ExceptionInfo #"status 400"
                (verify-body app {:email "nofield@test.com"
                                  :code code
                                  :extra-fields {"username" "ab"}}))))
         ;; Valid username should succeed
         (let [code (send-code app {:email "nofield@test.com"})
               body (verify-body app {:email "nofield@test.com"
                                      :code code
                                      :extra-fields {"username" "valid_user"}})]
           (is (true? (:created body)))))

       (testing "default (no create rule) allows signup"
         (rule-model/put! {:app-id app-id :code {}})
         (let [code (send-code app {:email "default@test.com"})
               body (verify-body app {:email "default@test.com"
                                      :code code})]
           (is (true? (:created body)))))

       (testing "extra-fields without create rule blocks signup"
         (let [code (send-code app {:email "norule@test.com"})]
           (is (thrown-with-msg?
                ExceptionInfo #"status 400"
                (verify-body app {:email "norule@test.com"
                                  :code code
                                  :extra-fields {"username" "sneaky"}})))))

       (testing "create rule does not run for existing users"
         (rule-model/put! {:app-id app-id
                           :code {"$users" {"allow" {"create" "false"}}}})
         ;; default@test.com already exists from previous test
         (let [code (send-code app {:email "default@test.com"})
               body (verify-body app {:email "default@test.com"
                                      :code code})]
           (is (false? (:created body)))))))))

(deftest users-create-rule-admin-bypass-test
  (with-empty-app
    (fn [{app-id :id :as app}]
      (testing "admin SDK bypasses create rule"
        (rule-model/put! {:app-id app-id
                          :code {"$users" {"allow" {"create" "false"}}}})
        (let [code (post-code-admin app {:email "admin-bypass@test.com"})
              body (verify-code-body-admin app {:email "admin-bypass@test.com"
                                                :code code})]
          (is (true? (:created body)))
          (is (= "admin-bypass@test.com" (-> body :user :email))))))))

(deftest users-create-rule-oauth-test
  (with-empty-app
    (fn [{app-id :id}]
      (test-util/make-attrs app-id
                            [[:$users/username]])
      (let [provider (provider-model/create! {:app-id app-id
                                              :provider-name "clerk"})]

        (testing "create rule blocks oauth signup"
          (rule-model/put! {:app-id app-id
                            :code {"$users" {"allow" {"create" "false"}}}})
          (is (thrown-with-msg?
               ExceptionInfo #"Permission denied"
               (route/upsert-oauth-link! {:email "oauth-blocked@test.com"
                                          :sub "oauth-sub-blocked"
                                          :app-id app-id
                                          :provider-id (:id provider)}))))

        (testing "create rule allows oauth signup when passing"
          (rule-model/put! {:app-id app-id
                            :code {"$users" {"allow" {"create" "true"}}}})
          (let [result (route/upsert-oauth-link! {:email "oauth-ok@test.com"
                                                  :sub "oauth-sub-ok"
                                                  :app-id app-id
                                                  :provider-id (:id provider)})]
            (is (true? (:created result)))))))))

(deftest users-create-rule-guest-test
  (with-empty-app
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/username]])

      (testing "extra-fields require an explicit create rule"
        (is (thrown-with-msg?
             ExceptionInfo #"status 400"
             (sign-in-guest-runtime app {:extra-fields {"username" "guest_user"}}))))

      (testing "create rule blocks guest signup"
        (rule-model/put! {:app-id app-id
                          :code {"$users" {"allow" {"create" "false"}}}})
        (is (thrown-with-msg?
             ExceptionInfo #"status 400"
             (sign-in-guest-runtime app))))

      (testing "create rule allows guest signup when passing"
        (rule-model/put! {:app-id app-id
                          :code {"$users" {"allow" {"create" "true"}}}})
        (let [guest (sign-in-guest-runtime app)]
          (is (= "guest" (:type guest)))))

      (testing "$default rules do not affect guest signup"
        (rule-model/put! {:app-id app-id
                          :code {"$default" {"allow" {"$default" "false"}}}})
        (let [guest (sign-in-guest-runtime app)]
          (is (= "guest" (:type guest))))))))

(deftest users-create-rule-transact-blocked-test
  (with-empty-app
    (fn [{app-id :id}]
      (testing "$users creation via transact is blocked even with create rule set to true"
        (rule-model/put! {:app-id app-id
                          :code {"$users" {"allow" {"create" "true"}}}})
        (let [user-id (random-uuid)
              attrs (attr-model/get-by-app-id app-id)
              id-attr (attr-model/seek-by-fwd-ident-name ["$users" "id"] attrs)
              ctx {:db {:conn-pool (aurora/conn-pool :write)}
                   :app-id app-id
                   :attrs attrs
                   :datalog-query-fn d/query
                   :rules (rule-model/get-by-app-id
                           (aurora/conn-pool :read) {:app-id app-id})
                   :current-user nil}]
          (is (thrown-with-msg?
               ExceptionInfo #"system entity"
               (permissioned-tx/transact!
                ctx
                [[:add-triple user-id (:id id-attr) user-id]]))))))))

(deftest upsert-oauth-link-enforces-shared-credentials-cap
  (with-empty-app
    (fn [app]
      (let [provider (provider-model/create! {:app-id (:id app)
                                              :provider-name "google"})]
        (testing "no cap check for non-shared-credentials clients"
          (with-redefs [shared-credentials-user-limit 1]
            (let [link (route/upsert-oauth-link! {:email "non-shared@example.com"
                                                  :sub "non-shared-sub"
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)
                                                  :use-shared-credentials? false})]
              (is (uuid? (:user_id link))))))
        (testing "first sign-up under the cap succeeds for shared-credentials clients"
          (with-redefs [shared-credentials-user-limit 2]
            (let [link (route/upsert-oauth-link! {:email "shared-1@example.com"
                                                  :sub "shared-1-sub"
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)
                                                  :use-shared-credentials? true})]
              (is (uuid? (:user_id link))))))
        (testing "hitting the cap rejects the new-user sign-up"
          (with-redefs [shared-credentials-user-limit 2]
            (is (thrown-with-msg?
                 ExceptionInfo
                 #"Shared dev credentials are limited"
                 (route/upsert-oauth-link! {:email "shared-over@example.com"
                                            :sub "shared-over-sub"
                                            :app-id (:id app)
                                            :provider-id (:id provider)
                                            :use-shared-credentials? true})))))
        (testing "returning users (same sub) are not blocked by the cap"
          (with-redefs [shared-credentials-user-limit 2]
            (let [link (route/upsert-oauth-link! {:email "shared-1@example.com"
                                                  :sub "shared-1-sub"
                                                  :app-id (:id app)
                                                  :provider-id (:id provider)
                                                  :use-shared-credentials? true})]
              (is (uuid? (:user_id link))))))))))

(deftest oauth-id-token-audience
  (let [discovery {:issuer "https://idp.example.com"
                   :jwks_uri "https://idp.example.com/jwks"}]
    ;; The token's signature is not checked: the provider's keys are not there.
    (with-redefs [oauth/fetch-discovery (constantly {:data discovery})
                  oauth/get-discovery (constantly discovery)
                  jwt/verify-jwt (fn [{:keys [jwt]}] (JWT/decode jwt))]
      (with-empty-app
        (fn [{app-id :id}]
          (let [provider (provider-model/create! {:app-id app-id
                                                  :provider-name "idp"})
                add-client (fn [client-name client-secret meta]
                             (app-oauth-client-model/create!
                              {:app-id app-id
                               :provider-id (:id provider)
                               :client-name client-name
                               :client-id "client-id"
                               :client-secret client-secret
                               :discovery-endpoint "https://idp.example.com/.well-known/openid-configuration"
                               :meta meta}))
                sign-in (fn [client-name {:keys [audience email email-verified?]}]
                          (-> (request {:method :post
                                        :url "/runtime/oauth/id_token"
                                        :body {:app_id app-id
                                               :client_name client-name
                                               :id_token (-> (JWT/create)
                                                             (.withIssuer "https://idp.example.com")
                                                             (.withAudience (into-array String [audience]))
                                                             (.withSubject ^String email)
                                                             (.withClaim "email" ^String email)
                                                             (.withClaim "email_verified" ^Boolean email-verified?)
                                                             (.sign (Algorithm/HMAC256 "secret")))}})
                              :body
                              :user))
                refusal (fn [client-name token]
                          (try
                            (sign-in client-name token)
                            nil
                            (catch ExceptionInfo e
                              (-> e ex-data :body :hint :errors first :message))))]
            (add-client "with-secret" "client-secret" {"allowUnverifiedEmail" true})
            (add-client "without-secret" nil nil)
            (add-client "without-secret-unverified" nil {"allowUnverifiedEmail" true})

            (testing "a client with a secret"
              (testing "refuses a token for another client"
                (is (= "The id_token was generated for the wrong OAuth client."
                       (refusal "with-secret" {:audience "another-client-id"
                                               :email "other@example.com"
                                               :email-verified? true})))
                (is (nil? (app-user-model/get-by-email {:app-id app-id
                                                        :email "other@example.com"}))))
              (testing "takes a token for its own client id"
                (is (= "own@example.com"
                       (:email (sign-in "with-secret" {:audience "client-id"
                                                       :email "own@example.com"
                                                       :email-verified? true})))))
              (testing "takes no email that is not verified, whatever its meta"
                (let [user (sign-in "with-secret" {:audience "client-id"
                                                   :email "unverified@example.com"
                                                   :email-verified? false})]
                  (is (uuid? (parse-uuid (:id user))))
                  (is (nil? (:email user))))))

            (testing "a client without a secret"
              (testing "takes a token for any audience"
                (is (= "any@example.com"
                       (:email (sign-in "without-secret" {:audience "another-client-id"
                                                          :email "any@example.com"
                                                          :email-verified? true})))))
              (testing "takes no email that is not verified"
                (let [user (sign-in "without-secret" {:audience "another-client-id"
                                                      :email "refused@example.com"
                                                      :email-verified? false})]
                  (is (uuid? (parse-uuid (:id user))))
                  (is (nil? (:email user)))))
              (testing "takes an email that is not verified when its meta allows it"
                (is (= "allowed@example.com"
                       (:email (sign-in "without-secret-unverified"
                                        {:audience "another-client-id"
                                         :email "allowed@example.com"
                                         :email-verified? false}))))))))))))

(deftest assert-authorized-redirect-uri!
  (with-empty-app
    (fn [app]
      (app-authorized-redirect-origin-model/add!
       {:app-id (:id app)
        :service "generic"
        :params ["example.com"]})
      (let [shared-client {:app_id (:id app) :use_shared_credentials true}
            custom-client {:app_id (:id app) :use_shared_credentials false}]
        (testing "authorized origin always works regardless of shared-credentials flag"
          (is (nil? (route/assert-authorized-redirect-uri! shared-client "https://example.com/cb")))
          (is (nil? (route/assert-authorized-redirect-uri! custom-client "https://example.com/cb"))))
        (testing "shared-credentials clients get the localhost / exp default fallback"
          (is (nil? (route/assert-authorized-redirect-uri! shared-client "http://localhost:3000")))
          (is (nil? (route/assert-authorized-redirect-uri! shared-client "https://localhost:8443")))
          (is (nil? (route/assert-authorized-redirect-uri! shared-client "exp://192.168.1.5:8081"))))
        (testing "non-shared clients do not get the default fallback"
          (is (thrown-with-msg?
               ExceptionInfo #"Invalid redirect_uri"
               (route/assert-authorized-redirect-uri! custom-client "http://localhost:3000")))
          (is (thrown-with-msg?
               ExceptionInfo #"Invalid redirect_uri"
               (route/assert-authorized-redirect-uri! custom-client "exp://192.168.1.5:8081"))))
        (testing "unauthorized domain rejected even with shared credentials"
          (is (thrown-with-msg?
               ExceptionInfo #"Invalid redirect_uri"
               (route/assert-authorized-redirect-uri! shared-client "https://attacker.com/cb"))))))))

(deftest assert-authorized-request-origin!
  (with-empty-app
    (fn [app]
      (app-authorized-redirect-origin-model/add!
       {:app-id (:id app)
        :service "generic"
        :params ["example.com"]})
      (let [shared-client {:app_id (:id app) :use_shared_credentials true}
            custom-client {:app_id (:id app) :use_shared_credentials false}]
        (testing "authorized origin always works"
          (is (nil? (route/assert-authorized-request-origin! custom-client "https://example.com"))))
        (testing "shared-credentials fall back to default match"
          (is (nil? (route/assert-authorized-request-origin! shared-client "http://localhost:3000"))))
        (testing "non-shared clients do not fall back"
          (is (thrown-with-msg?
               ExceptionInfo #"Unauthorized origin"
               (route/assert-authorized-request-origin! custom-client "http://localhost:3000"))))
        (testing "unauthorized origin rejected"
          (is (thrown-with-msg?
               ExceptionInfo #"Unauthorized origin"
               (route/assert-authorized-request-origin! shared-client "https://attacker.com"))))))))

(deftest oauth-start-cookie-is-sent-on-cross-site-callback
  (with-empty-app
    (fn [app]
      (app-authorized-redirect-origin-model/add!
       {:app-id (:id app)
        :service "generic"
        :params ["example.com"]})
      (let [provider (provider-model/create! {:app-id (:id app)
                                              :provider-name "github"})
            _ (app-oauth-client-model/create! {:app-id (:id app)
                                               :provider-id (:id provider)
                                               :client-name "github"
                                               :client-id "client-id"
                                               :client-secret "client-secret"})
            resp ((core/handler)
                  {:request-method :get
                   :uri "/runtime/oauth/start"
                   :query-string (str "app_id=" (:id app)
                                      "&client_name=github"
                                      "&redirect_uri=https%3A%2F%2Fexample.com%2Fcb")
                   :headers {}})
            cookie (first (get-in resp [:headers "Set-Cookie"]))]
        (is (= 302 (:status resp)))
        (is (string/starts-with? cookie "__session=instantdb_"))
        (is (string/includes? cookie "; Secure"))
        (is (string/includes? cookie "; SameSite=None"))))))

(defn- start-oauth
  "Starts an OAuth request that returns to https://example.com/cb?next=home.
   Returns the state param and the cookie that the callback needs."
  [app]
  (app-authorized-redirect-origin-model/add!
   {:app-id (:id app)
    :service "generic"
    :params ["example.com"]})
  (let [provider (provider-model/create! {:app-id (:id app)
                                          :provider-name "github"})
        _ (app-oauth-client-model/create! {:app-id (:id app)
                                           :provider-id (:id provider)
                                           :client-name "github"
                                           :client-id "client-id"
                                           :client-secret "client-secret"})
        resp ((core/handler)
              {:request-method :get
               :uri "/runtime/oauth/start"
               :query-string (str "app_id=" (:id app)
                                  "&client_name=github"
                                  "&redirect_uri=https%3A%2F%2Fexample.com%2Fcb%3Fnext%3Dhome")
               :headers {}})]
    {:state (second (re-find #"[?&]state=([^&]+)" (get-in resp [:headers "Location"])))
     :cookie (first (string/split (first (get-in resp [:headers "Set-Cookie"])) #";"))}))

(defn- oauth-callback-with
  "Calls the OAuth callback with the query string, as a form post if post? is set."
  [{:keys [query cookie post?]}]
  (with-redefs [tracer/*silence-exceptions?* (atom true)]
    ((core/handler)
     (merge {:uri "/runtime/oauth/callback"
             :headers (cond-> {}
                        cookie (assoc "cookie" cookie)
                        post? (assoc "content-type" "application/x-www-form-urlencoded"))}
            (if post?
              {:request-method :post
               :body (ByteArrayInputStream. (.getBytes ^String query "UTF-8"))}
              {:request-method :get
               :query-string query})))))

(deftest oauth-callback-returns-provider-errors-to-the-app
  (doseq [post? [false true]]
    (testing (if post? "form post" "query")
      (with-empty-app
        (fn [app]
          (let [{:keys [state cookie]} (start-oauth app)
                callback {:query (str "error=access_denied&state=" state)
                          :cookie cookie
                          :post? post?}
                resp (oauth-callback-with callback)]
            (is (= 302 (:status resp)))
            (is (= "https://example.com/cb?next=home&error=access_denied&_instant_oauth_redirect=true"
                   (get-in resp [:headers "Location"])))
            (testing "once"
              (is (= 400 (:status (oauth-callback-with callback)))))))))))

(deftest oauth-callback-returns-an-expired-request-to-the-app
  (with-empty-app
    (fn [app]
      (let [{:keys [state cookie]} (start-oauth app)
            resp (with-redefs [app-oauth-redirect-model/expired? (constantly true)]
                   (oauth-callback-with {:query (str "code=code&state=" state)
                                         :cookie cookie}))]
        (is (= 302 (:status resp)))
        (is (= "https://example.com/cb?next=home&error=The+request+is+expired.&_instant_oauth_redirect=true"
               (get-in resp [:headers "Location"])))))))

(deftest oauth-callback-returns-the-error-and-not-the-code
  (with-empty-app
    (fn [app]
      (let [{:keys [state cookie]} (start-oauth app)
            resp (oauth-callback-with {:query (str "error=access_denied&code=code&state=" state)
                                       :cookie cookie})]
        (is (= 302 (:status resp)))
        (is (= "https://example.com/cb?next=home&error=access_denied&_instant_oauth_redirect=true"
               (get-in resp [:headers "Location"])))))))

(deftest oauth-callback-does-not-redirect-a-request-it-cannot-match
  (with-empty-app
    (fn [app]
      (let [{:keys [state cookie]} (start-oauth app)
            rejection (fn [opts]
                        (let [resp (oauth-callback-with opts)]
                          (is (= 400 (:status resp)))
                          (is (nil? (get-in resp [:headers "Location"])))
                          (get (<-json (:body resp)) "error")))]
        (testing "no state"
          (is (= "Missing state param in OAuth redirect."
                 (rejection {:query "error=access_denied" :cookie cookie}))))
        (testing "unknown state"
          (is (= "Could not find OAuth request."
                 (rejection {:query (str "error=access_denied&state=" (:id app) (random-uuid))
                             :cookie cookie}))))
        (testing "no cookie"
          (is (= "Missing cookie."
                 (rejection {:query (str "error=access_denied&state=" state)}))))
        (testing "another browser's cookie"
          (is (= "Mismatch in OAuth request cookie."
                 (rejection {:query (str "error=access_denied&state=" state)
                             :cookie (str "__session=instantdb_" (random-uuid))}))))))))

(deftest oauth-callback-does-not-redirect-an-expired-request-of-another-browser
  (with-empty-app
    (fn [app]
      (let [{:keys [state]} (start-oauth app)
            resp (with-redefs [app-oauth-redirect-model/expired? (constantly true)]
                   (oauth-callback-with {:query (str "code=code&state=" state)
                                         :cookie (str "__session=instantdb_" (random-uuid))}))]
        (is (= 400 (:status resp)))
        (is (nil? (get-in resp [:headers "Location"])))))))

;; -----
;; Scope and user fields of an OIDC client's meta

(def ^:private oidc-discovery
  {:issuer "https://idp.example.com"
   :authorization_endpoint "https://idp.example.com/authorize"
   :token_endpoint "https://idp.example.com/token"
   :jwks_uri "https://idp.example.com/jwks"})

(defn- with-oidc-app
  "Calls f with an empty app that has an OIDC client named idp with the meta
   and that may redirect to example.com. The provider's discovery document is
   stubbed."
  [meta f]
  (with-redefs [oauth/fetch-discovery (constantly {:data oidc-discovery})
                oauth/get-discovery (constantly oidc-discovery)]
    (with-empty-app
      (fn [app]
        (app-authorized-redirect-origin-model/add!
         {:app-id (:id app)
          :service "generic"
          :params ["example.com"]})
        (let [provider (provider-model/create! {:app-id (:id app)
                                                :provider-name "idp"})]
          (app-oauth-client-model/create!
           {:app-id (:id app)
            :provider-id (:id provider)
            :client-name "idp"
            :client-id "client-id"
            :client-secret "client-secret"
            :discovery-endpoint "https://idp.example.com/.well-known/openid-configuration"
            :meta meta})
          (f app))))))

(defn- start-oidc [app]
  ((core/handler)
   {:request-method :get
    :uri "/runtime/oauth/start"
    :query-string (str "app_id=" (:id app)
                       "&client_name=idp"
                       "&redirect_uri=https%3A%2F%2Fexample.com%2Fcb")
    :headers {}}))

(defn- oidc-sign-in
  "Signs in through the code flow of the idp client, whose provider answers
   the code with an id token of the claims. Returns the body of the answer to
   the token request, which is sent with token-body."
  ([app claims] (oidc-sign-in app claims nil))
  ([app claims token-body]
   (let [start (start-oidc app)
         state (second (re-find #"[?&]state=([^&]+)" (get-in start [:headers "Location"])))
         cookie (first (string/split (first (get-in start [:headers "Set-Cookie"])) #";"))
         id-token (str "header."
                       (.encodeToString (Base64/getUrlEncoder)
                                        (.getBytes ^String (->json claims) "UTF-8"))
                       ".signature")
         callback (with-redefs [webhook-sender/safe-post-form
                                (constantly {:success? true
                                             :body (->json {:id_token id-token})})]
                    (oauth-callback-with {:query (str "code=code&state=" state)
                                          :cookie cookie
                                          :post? true}))
         code (second (re-find #"[?&]code=([^&]+)" (get-in callback [:headers "Location"])))]
     (:body (request {:method :post
                      :url "/runtime/oauth/token"
                      :body (merge {:app_id (:id app) :code code}
                                   token-body)})))))

(deftest oauth-start-asks-for-the-scope-of-the-clients-meta
  (let [scope (fn [meta]
                (with-oidc-app meta
                  (fn [app]
                    (-> (re-find #"[?&]scope=([^&]+)"
                                 (get-in (start-oidc app) [:headers "Location"]))
                        second
                        (URLDecoder/decode "UTF-8")))))]
    (testing "no meta"
      (is (= "email openid" (scope nil))))
    (testing "a meta without a scope"
      (is (= "email openid" (scope {"teamId" "team"}))))
    (testing "the meta's scope"
      (is (= "openid email profile" (scope {"scope" "openid email profile"}))))
    (testing "a scope without email and openid gets both"
      (is (= "profile email openid" (scope {"scope" " profile "})))
      (is (= "openid profile email" (scope {"scope" "openid  profile"}))))
    (testing "a scope that is no string"
      (is (= "email openid" (scope {"scope" ["profile"]}))))))

(deftest oauth-sign-up-takes-the-user-fields-from-the-provider
  (with-oidc-app {"scope" "openid email profile"
                  "userFields" {"given_name" "givenName"
                                "family_name" "familyName"}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/familyName :string]])

      (testing "a new account gets the fields, with no $users create rule"
        (let [body (oidc-sign-in app {:sub "ada"
                                      :email "ada@example.com"
                                      :email_verified true
                                      :given_name "Ada"
                                      :family_name "Lovelace"
                                      :picture "https://example.com/ada.png"})]
          (is (true? (:created body)))
          (is (= {:email "ada@example.com"
                  :givenName "Ada"
                  :familyName "Lovelace"
                  :imageURL "https://example.com/ada.png"}
                 (select-keys (:user body)
                              [:email :givenName :familyName :imageURL])))))

      (testing "an account that signs in again keeps its fields"
        (let [body (oidc-sign-in app {:sub "ada"
                                      :email "ada@example.com"
                                      :email_verified true
                                      :given_name "Augusta"
                                      :family_name "King"})
              user (app-user-model/get-by-email {:app-id app-id
                                                 :email "ada@example.com"})]
          (is (false? (:created body)))
          (is (= "Ada" (:givenName user)))
          (is (= "Lovelace" (:familyName user))))))))

(deftest oauth-sign-in-writes-the-user-fields-an-account-lacks
  (with-oidc-app {"userFields" {"given_name" "givenName"
                                "family_name" "familyName"
                                "preferred_username" "username"
                                "azp" "clientId"}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/familyName]
                             [:$users/username :unique?]
                             [:$users/clientId]])
      (let [sign-in (fn [email extra-fields claims]
                      (app-user-model/create! {:app-id app-id
                                               :email email
                                               :type "user"
                                               :extra-fields extra-fields})
                      (let [body (oidc-sign-in app (merge {:sub email
                                                           :email email
                                                           :email_verified true}
                                                          claims))]
                        (is (false? (:created body)))
                        (select-keys (:user body)
                                     [:givenName :familyName :username :client_id])))]
        (testing "an account with none of the fields gets them"
          (is (= {:givenName "Ada" :familyName "Lovelace"}
                 (sign-in "ada@example.com"
                          {}
                          {:given_name "Ada" :family_name "Lovelace"})))
          (is (= {:givenName "Joan" :familyName "Clarke"}
                 (sign-in "joan@example.com"
                          {"givenName" nil}
                          {:given_name "Joan" :family_name "Clarke"}))))

        (testing "an account with one of the fields gets the other"
          (is (= {:givenName "Gracie" :familyName "Hopper"}
                 (sign-in "grace@example.com"
                          {"givenName" "Gracie"}
                          {:given_name "Grace" :family_name "Hopper"})))
          (is (= {:givenName "Katherine" :familyName "Goble"}
                 (sign-in "katherine@example.com"
                          {"familyName" "Goble"}
                          {:given_name "Katherine" :family_name "Johnson"}))))

        (testing "an account with both keeps them"
          (is (= {:givenName "Meg" :familyName "Hamilton"}
                 (sign-in "margaret@example.com"
                          {"givenName" "Meg" "familyName" "Hamilton"}
                          {:given_name "Margaret" :family_name "Heafield"}))))

        (testing "a field set to an empty string stays"
          (is (= {:givenName "" :familyName "Hopper"}
                 (sign-in "empty@example.com"
                          {"givenName" ""}
                          {:given_name "Grace" :family_name "Hopper"}))))

        (testing "a field the provider does not send stays unset"
          (is (= {:familyName "Liskov"}
                 (sign-in "barbara@example.com"
                          {}
                          {:family_name "Liskov"}))))

        (testing "an attribute an entity is read with another name for keeps its value"
          (is (= {:client_id "mine"}
                 (sign-in "radia@example.com"
                          {"clientId" "mine"}
                          {:azp "provider"}))))

        (testing "a field the schema cannot take is left out"
          (is (= {:givenName "Frances"}
                 (sign-in "frances@example.com"
                          {}
                          {:given_name "Frances" :preferred_username "fran"}))))

        (testing "the fields come at a later sign-in too"
          (let [body (oidc-sign-in app {:sub "barbara@example.com"
                                        :email "barbara@example.com"
                                        :email_verified true
                                        :given_name "Barbara"
                                        :family_name "Huberman"})]
            (is (= {:givenName "Barbara" :familyName "Liskov"}
                   (select-keys (:user body) [:givenName :familyName])))))))))

(deftest oauth-sign-in-of-a-guest-with-an-account-fills-the-account
  (with-oidc-app {"userFields" {"given_name" "givenName"
                                "family_name" "familyName"}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/familyName]])
      (let [user (app-user-model/create! {:app-id app-id
                                          :email "robert@example.com"
                                          :type "user"
                                          :extra-fields {"familyName" "Drop"}})
            guest (sign-in-guest-admin app {:extra-fields {"givenName" "Bob"}})
            body (oidc-sign-in app
                               {:sub "robert"
                                :email "robert@example.com"
                                :email_verified true
                                :given_name "Robert"
                                :family_name "Tables"}
                               {:refresh_token (:refresh_token guest)})]
        (is (false? (:created body)))
        (is (= {:id (str (:id user))
                :givenName "Robert"
                :familyName "Drop"}
               (select-keys (:user body) [:id :givenName :familyName])))))))

(deftest oauth-sign-up-leaves-out-a-user-field-the-schema-cannot-take
  (with-oidc-app {"userFields" {"given_name" "givenName"
                                "nickname" "nickname"
                                "sub" "id"
                                "alias" "email"
                                "role" "type"
                                "avatar" "imageURL"
                                "preferred_username" "username"
                                "age" "age"
                                "team" "team"
                                "department" "x/type"
                                "squad" "x/email"}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/username :unique?]
                             [:$users/age :number]
                             [[:$users/team :teams/members]]
                             [(keyword "$users" "x/type")]])
      (let [left-out (atom {})
            record-info! tracer/record-info!
            body (with-redefs [tracer/record-info!
                               (fn [{:keys [name attributes] :as opts}]
                                 (when (= "app-user/provider-field-left-out" name)
                                   (swap! left-out assoc (:field attributes) (:reason attributes)))
                                 (record-info! opts))]
                   (oidc-sign-in app {:sub "ada"
                                      :email "ada@example.com"
                                      :email_verified true
                                      :given_name "Ada"
                                      :nickname "countess"
                                      :alias "other@example.com"
                                      :role "admin"
                                      :avatar "https://example.com/other.png"
                                      :preferred_username "ada"
                                      :age "36"
                                      :team (str (random-uuid))
                                      :department "guest"
                                      :squad "squad@example.com"}))
            user (app-user-model/get-by-email {:app-id app-id
                                               :email "ada@example.com"})]
        (is (true? (:created body)))
        (is (= (str (:id user)) (-> body :user :id)))
        (is (= "ada@example.com" (-> body :user :email)))
        (is (= "Ada" (:givenName user)))
        (is (= "user" (:type user)))
        (is (nil? (:imageURL user)))
        (is (nil? (:nickname user)))
        (is (nil? (:username user)))
        (is (nil? (:age user)))
        (is (nil? (:team user)))
        (testing "an attribute with a slash in its name is that attribute"
          (is (= "guest" (get user (keyword "x/type")))))
        (is (= {"nickname" "unknown"
                "id" "system"
                "email" "system"
                "type" "system"
                "imageURL" "system"
                "username" "unique"
                "age" "type"
                "team" "link"
                "x/email" "unknown"}
               @left-out))))))

(deftest oauth-sign-up-leaves-out-a-claim-that-is-no-plain-string
  (with-oidc-app {"userFields" {"given_name" "givenName"
                                "family_name" "familyName"
                                "name" "fullName"
                                "locale" "locale"
                                "zoneinfo" "zone"
                                "nickname" "nickname"
                                "hd" 5}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/familyName]
                             [:$users/fullName]
                             [:$users/locale]
                             [:$users/zone]
                             [:$users/nickname]])
      (let [longest (apply str (repeat oauth/max-user-field-length "a"))
            body (oidc-sign-in app {:sub "ada"
                                    :email "ada@example.com"
                                    :email_verified true
                                    :given_name "  "
                                    :family_name {:value "Lovelace"}
                                    :name (str longest "a")
                                    :nickname longest
                                    :locale "en-GB"
                                    :hd "example.com"})]
        (is (true? (:created body)))
        (is (= {:locale "en-GB" :nickname longest}
               (select-keys (:user body)
                            [:givenName :familyName :fullName :locale :zone :nickname])))))))

(deftest oauth-sign-up-with-user-fields-that-are-no-map
  (with-oidc-app {"userFields" "given_name"}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id [[:$users/givenName]])
      (let [body (oidc-sign-in app {:sub "ada"
                                    :email "ada@example.com"
                                    :email_verified true
                                    :given_name "Ada"})]
        (is (true? (:created body)))
        (is (nil? (-> body :user :givenName)))))))

(deftest oauth-sign-up-of-a-guest-keeps-the-values-the-guest-has
  (with-oidc-app {"userFields" {"given_name" "givenName"
                                "family_name" "familyName"
                                "azp" "clientId"}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/familyName]
                             [:$users/clientId]])
      (let [guest (sign-in-guest-admin app {:extra-fields {"givenName" "Bob"
                                                           "clientId" "mine"}})
            body (oidc-sign-in app
                               {:sub "robert"
                                :email "robert@example.com"
                                :email_verified true
                                :given_name "Robert"
                                :family_name "Tables"
                                :azp "provider"}
                               {:refresh_token (:refresh_token guest)})]
        (is (true? (:created body)))
        (is (= {:id (:id guest)
                :type "user"
                :givenName "Bob"
                :familyName "Tables"
                :client_id "mine"}
               (select-keys (:user body)
                            [:id :type :givenName :familyName :client_id])))))))

(deftest oauth-sign-up-with-user-fields-beside-the-clients-extra-fields
  (with-oidc-app {"userFields" {"given_name" "givenName"}}
    (fn [{app-id :id :as app}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/username]])

      (testing "extra fields need a $users create rule as without user fields"
        (is (thrown-with-msg?
             ExceptionInfo #"status 400"
             (oidc-sign-in app
                           {:sub "ada"
                            :email "ada@example.com"
                            :email_verified true
                            :given_name "Ada"}
                           {:extra_fields {:username "ada"}})))
        (is (nil? (app-user-model/get-by-email {:app-id app-id
                                                :email "ada@example.com"}))))

      (testing "the rule sees the client's fields, and the provider's value is written"
        (rule-model/put! {:app-id app-id
                          :code {"$users" {"allow" {"create" "data.givenName == 'Client'"}}}})
        (let [body (oidc-sign-in app
                                 {:sub "ada"
                                  :email "ada@example.com"
                                  :email_verified true
                                  :given_name "Ada"}
                                 {:extra_fields {:username "ada"
                                                 :givenName "Client"}})]
          (is (true? (:created body)))
          (is (= "ada" (-> body :user :username)))
          (is (= "Ada" (-> body :user :givenName)))))

      (testing "a rule that refuses the sign-up refuses it with user fields too"
        (rule-model/put! {:app-id app-id
                          :code {"$users" {"allow" {"create" "false"}}}})
        (is (thrown-with-msg?
             ExceptionInfo #"status 400"
             (oidc-sign-in app {:sub "grace"
                                :email "grace@example.com"
                                :email_verified true
                                :given_name "Grace"})))))))

(deftest oauth-id-token-sign-up-takes-the-user-fields-from-the-token
  (with-oidc-app {"userFields" {"given_name" "givenName"
                                "family_name" "familyName"
                                "locale" "locale"}}
    (fn [{app-id :id}]
      (test-util/make-attrs app-id
                            [[:$users/givenName]
                             [:$users/familyName]
                             [:$users/locale]])
      (let [sign-in (fn [given-name]
                      (let [id-token (-> (JWT/create)
                                         (.withIssuer "https://idp.example.com")
                                         (.withAudience (into-array String ["client-id"]))
                                         (.withSubject "ada")
                                         (.withClaim "email" "ada@example.com")
                                         (.withClaim "email_verified" true)
                                         (.withClaim "given_name" ^String given-name)
                                         (.withClaim "family_name" "  ")
                                         (.withClaim "locale" (Integer/valueOf 5))
                                         (.sign (Algorithm/HMAC256 "secret")))]
                        (with-redefs [jwt/verify-jwt (fn [{:keys [jwt]}] (JWT/decode jwt))]
                          (:body (request {:method :post
                                           :url "/runtime/oauth/id_token"
                                           :body {:app_id app-id
                                                  :client_name "idp"
                                                  :id_token id-token}})))))]
        (testing "a new account gets the fields that are plain strings"
          (let [body (sign-in "Ada")]
            (is (true? (:created body)))
            (is (= {:givenName "Ada"}
                   (select-keys (:user body) [:givenName :familyName :locale])))))

        (testing "an account that signs in again keeps its fields"
          (let [body (sign-in "Augusta")]
            (is (false? (:created body)))
            (is (= "Ada" (-> body :user :givenName)))))))))
