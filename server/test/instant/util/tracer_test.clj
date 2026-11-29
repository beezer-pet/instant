(ns instant.util.tracer-test
  (:require
   [clojure.string :as string]
   [clojure.test :as test :refer [deftest is testing]]
   [instant.config :as config]
   [instant.flags :as flags]
   [instant.log-config :as log-config]
   [instant.log-config-test :refer [fields-of parse-logfmt]]
   [instant.util.exception :as ex]
   [instant.util.logging-exporter :as logging-exporter]
   [instant.util.tracer :as tracer])
  (:import
   (ch.qos.logback.classic Level Logger)
   (ch.qos.logback.classic.spi ILoggingEvent)
   (ch.qos.logback.core AppenderBase)
   (io.opentelemetry.api.trace Span Tracer)
   (io.opentelemetry.sdk.common CompletableResultCode)
   (io.opentelemetry.sdk.trace SdkTracerProvider)
   (io.opentelemetry.sdk.trace.data ExceptionEventData SpanData)
   (io.opentelemetry.sdk.trace.export SimpleSpanProcessor SpanExporter)
   (java.io IOException)
   (java.nio.channels ClosedChannelException)
   (java.util.concurrent ExecutionException)
   (org.slf4j LoggerFactory)
   (org.slf4j.event KeyValuePair)))

(defn capturing-exporter ^SpanExporter [exported]
  (reify SpanExporter
    (export [_this spans]
      (swap! exported into spans)
      (CompletableResultCode/ofSuccess))
    (flush [_this]
      (CompletableResultCode/ofSuccess))
    (shutdown [_this]
      (CompletableResultCode/ofSuccess))))

(defn start-span ^Span [^Tracer otel-tracer ^String span-name]
  (.startSpan (.spanBuilder otel-tracer span-name)))

(defn exported-span-names
  "Records an ok span, an error span and a span with a silenced exception,
   and returns the names of the spans that reached the wrapped exporter."
  []
  (let [exported (atom [])
        provider (-> (SdkTracerProvider/builder)
                     (.addSpanProcessor (SimpleSpanProcessor/create
                                         (tracer/make-honeycomb-exporter
                                          (capturing-exporter exported))))
                     (.build))
        otel-tracer (.get provider "test")]
    (try
      (.end (start-span otel-tracer "ok"))

      (let [span (start-span otel-tracer "error")]
        (tracer/add-exception! span (Exception. "oops") {:escaping? false})
        (.end span))

      (let [span (start-span otel-tracer "silenced")]
        (tracer/with-exceptions-silencer [silence!]
          (silence! true)
          (tracer/add-exception! span (Exception. "oops") {:escaping? false}))
        (.end span))

      (map (fn [^SpanData span] (.getName span)) @exported)
      (finally
        (.close provider)))))

(deftest honeycomb-exporter-respects-error-spans-only-toggle
  (testing "exports every span by default"
    (binding [flags/*toggle-overrides* {:honeycomb-error-spans-only? false}]
      (is (= ["ok" "error" "silenced"] (exported-span-names)))))

  (testing "only exports error spans when the toggle is on"
    (binding [flags/*toggle-overrides* {:honeycomb-error-spans-only? true}]
      (is (= ["error"] (exported-span-names))))))

(defn key-values [^ILoggingEvent event]
  (into {} (map (fn [^KeyValuePair kv] [(.-key kv) (.-value kv)]))
        (.getKeyValuePairs event)))

(defn logged
  "Records `exception` on a span as the span it escapes, with the span log
   off as on a self-hosted server and the log as logfmt or not by
   `logfmt?`, and returns the span's trace id, the events the tracer logged
   for it, each with the fields of its logfmt line, encoded as the logfmt
   console appender would encode it, and the exported span."
  [logfmt? exception]
  (let [exported (atom [])
        provider (-> (SdkTracerProvider/builder)
                     (.addSpanProcessor (SimpleSpanProcessor/create
                                         (capturing-exporter exported)))
                     (.build))
        span (start-span (.get provider "test") "test-span")
        trace-id (.getTraceId (.getSpanContext span))
        thread (.getName (Thread/currentThread))
        events (atom [])
        ^Logger logger (LoggerFactory/getLogger "instant.util.tracer")
        appender (doto (proxy [AppenderBase] []
                         (append [^ILoggingEvent event]
                           (when (= thread (.getThreadName event))
                             (swap! events conj
                                    {:event event
                                     :bytes (log-config/event->logfmt-bytes event)}))))
                   (.start))]
    (.addAppender logger appender)
    (.setAdditive logger false)
    (try
      (with-redefs [logging-exporter/log-spans? false
                    config/use-logfmt? logfmt?]
        (binding [test/*report-counters* nil]
          (tracer/add-exception! span exception {:escaping? true})))
      (.end span)
      {:trace-id trace-id
       :events (mapv (fn [{:keys [bytes] :as e}]
                       (merge e (fields-of bytes)))
                     @events)
       :span (first @exported)}
      (finally
        (.detachAppender logger appender)
        (.setAdditive logger true)
        (.close provider)))))

(defn caught [f]
  (try (f) (catch Exception e e)))

(defn refused []
  (caught #(ex/assert-permitted! :perms-pass? ["books" :object] false)))

(deftest a-handled-outcome-is-one-line
  (doseq [logfmt? [false true]
          [label exception type message]
          [["a refused write" (refused)
            "permission-denied" "Permission denied: not perms-pass?"]
           ["a message with a newline"
            (caught #(ex/throw+ {::ex/type ::ex/record-not-unique
                                 ::ex/message "Record not unique\n  Detail: Key (id)=(1) already exists."}))
            "record-not-unique" "Record not unique\n  Detail: Key (id)=(1) already exists."]
           ["an instant exception inside another"
            (ExecutionException. (caught #(ex/throw-session-missing! 1)))
            "session-missing" "Session missing for id: 1"]
           ["a closed websocket"
            (IOException. "UT002002: Channel is closed")
            "connection-closed" "java.io.IOException: UT002002: Channel is closed"]
           ["a closed channel"
            (ClosedChannelException.)
            "connection-closed" "java.nio.channels.ClosedChannelException"]]]
    (testing (str label (if logfmt? ", logfmt" ", pattern"))
      (let [{:keys [events trace-id ^SpanData span]} (logged logfmt? exception)
            [{:keys [^ILoggingEvent event fields]}] events]
        (is (= 1 (count events)))
        (is (= Level/INFO (.getLevel event)))
        (is (nil? (.getThrowableProxy event)))
        (is (= {"instant_type" type} (key-values event)))
        (testing "and the logfmt line has its type and trace id as fields"
          (is (= ["INFO" type trace-id]
                 (map fields ["level" "instant_type" "trace_id"]))))
        (if logfmt?
          (is (= message (fields "message")))
          (testing "and the message holds its type, message and trace id"
            (is (= [["instant_type" type]
                    ["exception_message" message]
                    ["trace_id" trace-id]]
                   (parse-logfmt (.getFormattedMessage event))))))
        (testing "and the span keeps the exception"
          (is (= [exception]
                 (keep (fn [e]
                         (when (instance? ExceptionEventData e)
                           (.getException ^ExceptionEventData e)))
                       (.getEvents span)))))))))

(deftest a-failure-keeps-its-trace
  (doseq [logfmt? [false true]
          [label exception]
          [["an unknown exception" (Exception. "boom")]
           ["an exception without a message" (NullPointerException.)]
           ["an error" (AssertionError. "boom")]
           ["an instant exception of no handled type"
            (caught #(ex/throw+ {::ex/type ::ex/sql-exception
                                 ::ex/message "SQL Exception: deadlock-detected"}))]
           ["a socket error that is not a closed channel"
            (caught #(ex/throw-socket-error! 1 (IOException. "Connection reset by peer")))]
           ["a failed rollback after a refused write"
            (ex-info "Unable to rollback transaction"
                     {:rollback (Exception. "connection lost") :handling (refused)})]]]
    (testing (str label (if logfmt? ", logfmt" ", pattern"))
      (let [{:keys [events trace-id]} (logged logfmt? exception)
            [{:keys [^ILoggingEvent event fields]}] events
            class-name (.getName (class exception))]
        (is (= 1 (count events)))
        (is (= Level/ERROR (.getLevel event)))
        (is (= class-name (some-> event .getThrowableProxy .getClassName)))
        (is (= {} (key-values event)))
        (testing "and the logfmt line has its trace id and its whole trace"
          (is (= ["ERROR" trace-id class-name]
                 (map fields ["level" "trace_id" "exception_type"])))
          (is (string/starts-with? (fields "exception_stacktrace")
                                   (str exception "\n\tat "))))
        (is (= (if logfmt?
                 (or (.getMessage ^Throwable exception) class-name)
                 (str "trace_id=" trace-id))
               (fields "message")))))))
