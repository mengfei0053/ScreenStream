package info.dvkr.screenstream.webrtc.internal

import io.ktor.http.CacheControl
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.withCharset
import io.ktor.server.application.install
import io.ktor.server.cio.CIO
import io.ktor.server.cio.CIOApplicationEngine
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.embeddedServer
import io.ktor.server.plugins.defaultheaders.DefaultHeaders
import io.ktor.server.response.cacheControl
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.websocket.DefaultWebSocketServerSession
import io.ktor.server.websocket.WebSockets
import io.ktor.server.websocket.pingPeriod
import io.ktor.server.websocket.timeout
import io.ktor.server.websocket.webSocket
import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import io.ktor.websocket.readText
import io.screenstream.shared.logging.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.json.JSONArray
import org.json.JSONObject
import org.webrtc.IceCandidate
import org.webrtc.PeerConnection.IceServer
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration.Companion.seconds

internal class SocketSignaling(
    private val environment: WebRtcEnvironment,
    private val eventListener: EventListener,
    private val passwordVerifier: PasswordVerifier,
    private val log: Logger
) {

    internal fun interface PasswordVerifier {
        fun isValid(streamId: StreamId, password: String): Boolean
    }

    internal sealed class Error(internal val retry: Boolean, internal val log: Boolean) : Exception() {
        internal class LocalServerError(override val message: String, override val cause: Throwable? = null, retry: Boolean = true) :
            Error(retry, true)
    }

    internal interface EventListener {
        fun onSocketConnected()
        fun onSocketDisconnected(reason: String)
        fun onStreamCreated(streamId: StreamId)
        fun onStreamRemoved()
        fun onClientJoin(clientId: ClientId, joinAttemptId: AttemptId, iceServers: List<IceServer>)
        fun onClientLeave(clientId: ClientId, joinAttemptId: AttemptId)
        fun onClientNotFound(key: NegotiationKey, reason: String)
        fun onClientStartNotFound(key: ClientSessionKey, reason: String)
        fun onClientAnswer(clientId: ClientId, negotiationAttemptId: AttemptId, answer: Answer)
        fun onClientCandidate(clientId: ClientId, negotiationAttemptId: AttemptId, candidate: IceCandidate)
        fun onError(cause: Error)
    }

    private data class ViewerConnection(
        val clientId: ClientId,
        val joinAttemptId: AttemptId,
        val session: DefaultWebSocketServerSession,
        val outbox: Channel<String>,
    )

    private val random = SecureRandom()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val destroyed = AtomicBoolean(false)
    private val viewers = ConcurrentHashMap<ClientId, ViewerConnection>()

    @Volatile
    private var server: EmbeddedServer<CIOApplicationEngine, CIOApplicationEngine.Configuration>? = null

    @Volatile
    private var boundPort: Int = environment.defaultPort

    @Volatile
    private var activeStreamId: StreamId = StreamId.EMPTY

    @Volatile
    private var streamingActive: Boolean = false

    private val viewerHtml: String by lazy {
        runCatching {
            environment.appContext.assets.open("lan_webrtc_viewer.html").bufferedReader(Charsets.UTF_8).use { it.readText() }
        }.getOrElse {
            "<!doctype html><html><body><h3>ScreenStream LAN WebRTC viewer asset missing</h3></body></html>"
        }
    }

    internal fun socketId(): String? = if (!destroyed.get() && server != null) "lan:$boundPort" else null

    internal fun currentServerUrl(): String = environment.getLanServerUrl(boundPort)

    internal fun startLocalServer() {
        if (destroyed.get()) return
        scope.launch {
            var lastFailure: Throwable? = null
            val startPort = environment.defaultPort
            for (port in startPort..(startPort + 10)) {
                if (destroyed.get()) return@launch
                try {
                    val created = createKtorServer(port)
                    created.start(wait = false)
                    if (destroyed.get()) {
                        runCatching { created.stop(100, 500) }
                        return@launch
                    }
                    server = created
                    boundPort = port
                    log.i("LocalSignaling.start", "LAN WebRTC server listening on 0.0.0.0:$port (${currentServerUrl()})")
                    eventListener.onSocketConnected()
                    return@launch
                } catch (cause: Throwable) {
                    lastFailure = cause
                    log.w("LocalSignaling.start", "Port $port unavailable: ${cause.message}")
                }
            }
            if (!destroyed.get()) {
                eventListener.onError(Error.LocalServerError("Unable to bind local WebRTC signaling port", lastFailure, retry = true))
            }
        }
    }

    private fun createKtorServer(port: Int): EmbeddedServer<CIOApplicationEngine, CIOApplicationEngine.Configuration> =
        embeddedServer(CIO, host = "0.0.0.0", port = port) {
            install(DefaultHeaders) {
                header(HttpHeaders.CacheControl, "no-store")
            }
            install(WebSockets) {
                pingPeriod = 15.seconds
                timeout = 30.seconds
                maxFrameSize = 2L * 1024L * 1024L
                masking = false
            }
            routing {
                get("/") {
                    call.response.cacheControl(CacheControl.NoStore(null))
                    call.respondText(viewerHtml, ContentType.Text.Html.withCharset(Charsets.UTF_8))
                }
                get("/index.html") {
                    call.response.cacheControl(CacheControl.NoStore(null))
                    call.respondText(viewerHtml, ContentType.Text.Html.withCharset(Charsets.UTF_8))
                }
                get("/api/info") {
                    val payload = JSONObject()
                        .put("streamId", activeStreamId.value)
                        .put("streaming", streamingActive)
                        .toString()
                    call.response.cacheControl(CacheControl.NoStore(null))
                    call.respondText(payload, ContentType.Application.Json.withCharset(Charsets.UTF_8))
                }
                webSocket("/ws") {
                    handleViewerSession(this)
                }
            }
        }

    private suspend fun handleViewerSession(session: DefaultWebSocketServerSession) {
        var registered: ViewerConnection? = null
        val outbox = Channel<String>(capacity = 128)
        val writerJob = scope.launch {
            try {
                for (text in outbox) {
                    if (!session.isActive) break
                    session.send(Frame.Text(text))
                }
            } catch (_: CancellationException) {
                // Normal shutdown
            } catch (cause: Throwable) {
                log.d("LocalSignaling.writer", "Send failed: ${cause.message}")
            }
        }

        try {
            for (frame in session.incoming) {
                if (frame !is Frame.Text) continue
                val text = frame.readText()
                val json = runCatching { JSONObject(text) }.getOrNull() ?: continue
                when (json.optString("type")) {
                    "ping" -> outbox.trySend("""{"type":"pong"}""")

                    "join" -> {
                        val reqStreamId = StreamId(json.optString("streamId").trim())
                        val reqPassword = json.optString("password").trim()
                        val curStreamId = activeStreamId
                        if (curStreamId.isEmpty()) {
                            outbox.trySend(
                                JSONObject().put("type", "error").put("message", "手机端串流尚未就绪").toString()
                            )
                            continue
                        }
                        if (reqStreamId != curStreamId || !passwordVerifier.isValid(reqStreamId, reqPassword)) {
                            outbox.trySend(
                                JSONObject().put("type", "error").put("message", "串流 ID 或密码不正确").toString()
                            )
                            continue
                        }
                        registered?.let { prev ->
                            if (viewers.remove(prev.clientId, prev)) {
                                eventListener.onClientLeave(prev.clientId, prev.joinAttemptId)
                            }
                        }
                        val clientId = ClientId("lan-${generateRandomHex(8)}")
                        val joinAttemptId = AttemptId.validOrEmpty(json.optString("joinAttemptId")).let {
                            if (it.isEmpty()) AttemptId.random() else it
                        }
                        val conn = ViewerConnection(clientId, joinAttemptId, session, outbox)
                        registered = conn
                        viewers[clientId] = conn
                        outbox.trySend(
                            JSONObject()
                                .put("type", "joined")
                                .put("clientId", clientId.value)
                                .put("streaming", streamingActive)
                                .toString()
                        )
                        eventListener.onClientJoin(clientId, joinAttemptId, emptyList())
                    }

                    "answer" -> {
                        val conn = registered ?: continue
                        val negotiationAttemptId = AttemptId.validOrEmpty(json.optString("negotiationAttemptId"))
                        val sdp = json.optString("sdp")
                        if (!negotiationAttemptId.isEmpty() && sdp.isNotBlank()) {
                            eventListener.onClientAnswer(conn.clientId, negotiationAttemptId, Answer(sdp))
                        }
                    }

                    "candidate" -> {
                        val conn = registered ?: continue
                        val negotiationAttemptId = AttemptId.validOrEmpty(json.optString("negotiationAttemptId"))
                        val candidateStr = json.optString("candidate")
                        if (!negotiationAttemptId.isEmpty() && candidateStr.isNotBlank()) {
                            val sdpMid = json.optString("sdpMid", "")
                            val sdpMLineIndex = json.optInt("sdpMLineIndex", 0)
                            eventListener.onClientCandidate(
                                conn.clientId,
                                negotiationAttemptId,
                                IceCandidate(sdpMid, sdpMLineIndex, candidateStr)
                            )
                        }
                    }
                }
            }
        } catch (_: CancellationException) {
            // Normal close
        } catch (cause: Throwable) {
            log.d("LocalSignaling.ws", "Viewer session ended: ${cause.message}")
        } finally {
            outbox.close()
            writerJob.cancel()
            registered?.let { conn ->
                if (viewers.remove(conn.clientId, conn)) {
                    eventListener.onClientLeave(conn.clientId, conn.joinAttemptId)
                }
            }
        }
    }

    internal fun sendStreamCreate(streamId: StreamId) {
        if (destroyed.get()) return
        val resolved = if (streamId.isEmpty()) StreamId(generateStreamId()) else streamId
        activeStreamId = resolved
        eventListener.onStreamCreated(resolved)
    }

    internal fun sendStreamRemove() {
        if (destroyed.get()) return
        streamingActive = false
        activeStreamId = StreamId.EMPTY
        disconnectAllViewers("StreamRemoved")
        eventListener.onStreamRemoved()
    }

    internal fun sendStreamStart() {
        if (destroyed.get()) return
        streamingActive = true
        val msg = """{"type":"stream_start"}"""
        viewers.values.forEach { it.outbox.trySend(msg) }
    }

    internal fun sendStreamStart(key: ClientSessionKey) {
        if (destroyed.get()) return
        streamingActive = true
        val conn = viewers[key.clientId]
        if (conn == null || conn.joinAttemptId != key.joinAttemptId) {
            eventListener.onClientStartNotFound(key, "ViewerDisconnected")
            return
        }
        conn.outbox.trySend("""{"type":"stream_start"}""")
    }

    internal fun sendStreamStop() {
        if (destroyed.get()) return
        streamingActive = false
        val msg = """{"type":"stream_stop"}"""
        viewers.values.forEach { it.outbox.trySend(msg) }
    }

    internal fun sendHostOffer(key: NegotiationKey, offer: Offer): Boolean {
        if (destroyed.get()) return false
        val conn = viewers[key.clientId]
        if (conn == null || conn.joinAttemptId != key.session.joinAttemptId) {
            eventListener.onClientNotFound(key, "ViewerNotFoundForOffer")
            return false
        }
        val payload = JSONObject()
            .put("type", "offer")
            .put("negotiationAttemptId", key.attemptId.value)
            .put("sdp", offer.description)
            .toString()
        val ok = conn.outbox.trySend(payload).isSuccess
        if (!ok) {
            eventListener.onClientNotFound(key, "OfferSendFailed")
        }
        return ok
    }

    internal fun sendHostCandidates(key: NegotiationKey, candidates: List<IceCandidate>) {
        if (destroyed.get() || candidates.isEmpty()) return
        val conn = viewers[key.clientId]
        if (conn == null || conn.joinAttemptId != key.session.joinAttemptId) {
            eventListener.onClientNotFound(key, "ViewerNotFoundForCandidates")
            return
        }
        val arr = JSONArray()
        for (c in candidates) {
            arr.put(
                JSONObject()
                    .put("sdpMid", c.sdpMid ?: "")
                    .put("sdpMLineIndex", c.sdpMLineIndex)
                    .put("candidate", c.sdp ?: "")
            )
        }
        val payload = JSONObject()
            .put("type", "candidates")
            .put("negotiationAttemptId", key.attemptId.value)
            .put("candidates", arr)
            .toString()
        if (!conn.outbox.trySend(payload).isSuccess) {
            eventListener.onClientNotFound(key, "CandidatesSendFailed")
        }
    }

    internal fun sendRemoveClients(clientIds: List<ClientId>, reason: String) {
        if (clientIds.isEmpty()) return
        val msg = JSONObject().put("type", "kicked").put("reason", reason).toString()
        for (id in clientIds) {
            val conn = viewers.remove(id) ?: continue
            conn.outbox.trySend(msg)
            scope.launch {
                runCatching { conn.session.close(CloseReason(CloseReason.Codes.NORMAL, reason)) }
            }
        }
    }

    internal fun destroy() {
        if (!destroyed.compareAndSet(false, true)) return
        streamingActive = false
        disconnectAllViewers("ServerDestroyed")
        val srv = server
        server = null
        scope.launch {
            runCatching { srv?.stop(150, 800) }
            scope.cancel()
        }
    }

    private fun disconnectAllViewers(reason: String) {
        val snapshot = viewers.values.toList()
        viewers.clear()
        val msg = JSONObject().put("type", "kicked").put("reason", reason).toString()
        for (conn in snapshot) {
            conn.outbox.trySend(msg)
            scope.launch {
                runCatching { conn.session.close(CloseReason(CloseReason.Codes.NORMAL, reason)) }
            }
        }
    }

    private fun generateStreamId(): String = String(CharArray(8) { ('0' + random.nextInt(10)) })

    private fun generateRandomHex(len: Int): String {
        val hex = "0123456789abcdef"
        return String(CharArray(len) { hex[random.nextInt(hex.length)] })
    }
}
