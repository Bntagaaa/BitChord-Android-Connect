package com.music.bitchord.playback.connect

import android.content.Context
import android.content.SharedPreferences
import android.media.AudioManager
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.util.Log
import androidx.media3.common.Player
import androidx.media3.exoplayer.ExoPlayer
import com.music.bitchord.data.connect.ConnectApiError
import com.music.bitchord.data.connect.ConnectClientFrame
import com.music.bitchord.data.connect.ConnectDiscoveryPacket
import com.music.bitchord.data.connect.ConnectHostInfo
import com.music.bitchord.data.connect.ConnectPairRequest
import com.music.bitchord.data.connect.ConnectPairResponse
import com.music.bitchord.data.connect.ConnectPlaybackState
import com.music.bitchord.data.connect.ConnectProtocol
import com.music.bitchord.data.connect.ConnectQueueState
import com.music.bitchord.data.connect.ConnectServerFrame
import com.music.bitchord.data.connect.ConnectTrack
import com.music.bitchord.data.connect.CrossControlLog
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.fromWireRepeat
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.isLocalOnlySong
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.toAndroidSong
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.toConnectTrack
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.toWireRepeat
import com.music.bitchord.playback.toMediaItem
import com.music.bitchord.playback.toSong
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.install
import io.ktor.server.cio.CIO
import io.ktor.server.cio.CIOApplicationEngine
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.embeddedServer
import io.ktor.server.plugins.origin
import io.ktor.server.request.receiveText
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.ktor.server.websocket.DefaultWebSocketServerSession
import io.ktor.server.websocket.WebSockets
import io.ktor.server.websocket.webSocket
import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import io.ktor.websocket.readText
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.net.BindException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.roundToInt

@Serializable
internal data class AndroidPairedPeer(
    val clientId: String,
    val clientName: String,
    val platform: String = "pc",
    val token: String,
    val pairedAtMs: Long = System.currentTimeMillis(),
)

internal data class AndroidPendingPairRequest(
    val requestId: String,
    val clientId: String,
    val clientName: String,
    val platform: String,
    val remoteAddress: String,
    val requestedAtMs: Long = System.currentTimeMillis(),
)

/**
 * Embedded HTTP + WebSocket Connect receiver on Android so BitChord Desktop can discover,
 * pair (1-tap Allow/Decline or PIN), and remotely control playback on the phone.
 */
object AndroidConnectHost {
    private const val TAG = "BitChordAndroidConnect"
    private const val PREFS_NAME = "bitchord_android_connect_server"
    private const val KEY_DEVICE_ID = "device_id"
    private const val KEY_PIN = "pairing_pin"
    private const val KEY_PAIRED_CLIENTS = "paired_clients_v1"
    private const val HEARTBEAT_MS = 3_000L
    private const val PAIR_PROMPT_TIMEOUT_MS = 30_000L
    private const val MAX_HTTP_BODY_BYTES = 16_384
    private const val MAX_WS_FRAME_BYTES = 262_144L

    data class ConnectedController(val sessionId: String, val deviceId: String?, val name: String)

    data class State(
        val running: Boolean = false,
        val port: Int = ConnectProtocol.DEFAULT_PORT,
        val deviceId: String = "",
        val deviceName: String = "",
        val pin: String = "",
        val connectedClientsCount: Int = 0,
        val controllers: List<ConnectedController> = emptyList(),
    )

    private class ActiveSession(
        val returnDeviceId: String?,
        val handoff: com.music.bitchord.data.connect.IncomingOutputHandoff = com.music.bitchord.data.connect.IncomingOutputHandoff(),
        val sessionId: String,
        val sessionEpoch: Long,
        val clientId: String,
        val clientName: String,
        val session: DefaultWebSocketServerSession,
        val sendMutex: Mutex = Mutex(),
        private val recentCommandIds: LinkedHashSet<String> = LinkedHashSet(),
    ) {
        fun markCommandSeen(commandId: String?): Boolean {
            if (commandId.isNullOrBlank()) return true
            synchronized(recentCommandIds) {
                if (!recentCommandIds.add(commandId)) return false
                if (recentCommandIds.size > 64) {
                    val first = recentCommandIds.firstOrNull()
                    if (first != null) recentCommandIds.remove(first)
                }
                return true
            }
        }
    }

    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
        isLenient = true
    }

    private val random = SecureRandom()
    private val main = Handler(Looper.getMainLooper())
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val pairedLock = Any()
    private val paired = LinkedHashMap<String, AndroidPairedPeer>()
    private val sessions = ConcurrentHashMap<String, ActiveSession>()
    private val pendingApprovals = ConcurrentHashMap<String, CompletableDeferred<Boolean>>()
    private val stateSeq = AtomicLong(0L)
    private val queueSeq = AtomicLong(0L)
    private val sessionEpochCounter = AtomicLong(0L)

    @Volatile private var appContext: Context? = null
    @Volatile private var prefs: SharedPreferences? = null
    @Volatile private var startPlayback: (() -> Unit)? = null
    @Volatile private var playerProvider: (() -> ExoPlayer?)? = null
    @Volatile private var server: EmbeddedServer<CIOApplicationEngine, CIOApplicationEngine.Configuration>? = null
    @Volatile private var boundPort: Int = ConnectProtocol.DEFAULT_PORT
    @Volatile private var nsdRegistration: NsdManager.RegistrationListener? = null
    @Volatile private var udpSocket: DatagramSocket? = null
    private var udpJob: Job? = null
    private var heartbeatJob: Job? = null
    private var starting = false
    private var listenerGeneration = 0L
    @Volatile private var deviceId: String = ""
    @Volatile private var deviceName: String = "Android Phone"
    @Volatile private var currentPin: String = ""

    private val _state = MutableStateFlow(State())
    val state: StateFlow<State> = _state.asStateFlow()

    private val _pendingPairRequest = MutableStateFlow<AndroidPendingPairRequest?>(null)
    internal val pendingPairRequest: StateFlow<AndroidPendingPairRequest?> = _pendingPairRequest.asStateFlow()

    fun currentPort(): Int = boundPort

    @Synchronized
    fun start(context: Context, playOnSession: (() -> Unit)? = null, player: () -> ExoPlayer?) {
        CrossControlLog.sink = { Log.d(TAG, it) }
        val app = context.applicationContext
        appContext = app
        startPlayback = playOnSession ?: { player()?.play() }
        playerProvider = player
        if (prefs == null) {
            prefs = app.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            deviceId = loadOrCreateDeviceId()
            deviceName = deviceDisplayName()
            currentPin = loadOrCreatePin()
            loadPairedClients()
        }
        if (server != null || starting) return
        starting = true
        val generation = ++listenerGeneration

        scope.launch {
            runCatching {
                val (engine, actualPort) = startKtorServer(ConnectProtocol.DEFAULT_PORT)
                synchronized(this@AndroidConnectHost) {
                    if (generation != listenerGeneration) {
                        engine.stop(gracePeriodMillis = 0L, timeoutMillis = 250L)
                        return@launch
                    }
                    server = engine
                    boundPort = actualPort
                    registerNsd(app, actualPort)
                    startUdpListener()
                    startHeartbeat()
                    _state.update {
                        it.copy(
                            running = true,
                            port = actualPort,
                            deviceId = deviceId,
                            deviceName = deviceName,
                            pin = currentPin,
                        )
                    }
                    starting = false
                }
                Log.i(TAG, "AndroidConnectHost listening on :$actualPort")
            }.onFailure { err ->
                synchronized(this@AndroidConnectHost) { if (generation == listenerGeneration) starting = false }
                Log.w(TAG, "Failed to start AndroidConnectHost", err)
            }
        }
    }

    @Synchronized
    fun checkListener() {
        val app = appContext ?: return
        val player = playerProvider ?: return
        if (server == null && !starting) start(app, startPlayback, player)
    }

    @Synchronized
    fun stop() {
        ++listenerGeneration
        starting = false
        heartbeatJob?.cancel()
        heartbeatJob = null
        stopUdpListener()
        unregisterNsd()
        pendingApprovals.values.forEach { it.complete(false) }
        pendingApprovals.clear()
        _pendingPairRequest.value = null
        val active = sessions.values.toList()
        sessions.clear()
        active.forEach { entry ->
            scope.launch {
                runCatching { entry.session.close(CloseReason(CloseReason.Codes.GOING_AWAY, "server_stopped")) }
            }
        }
        val running = server
        server = null
        if (running != null) {
            runCatching { running.stop(gracePeriodMillis = 200L, timeoutMillis = 800L) }
        }
        startPlayback = null
        playerProvider = null
        _state.update { it.copy(running = false, connectedClientsCount = 0, controllers = emptyList()) }
    }

    private fun connectedControllers() = sessions.values.map { ConnectedController(it.sessionId, it.returnDeviceId, it.clientName) }

    fun disconnectController(sessionId: String) {
        val entry = sessions[sessionId] ?: return
        scope.launch {
            entry.session.close(CloseReason(CloseReason.Codes.NORMAL, "settings_disconnect"))
        }
    }

    fun respondToPairRequest(requestId: String, allow: Boolean) {
        pendingApprovals.remove(requestId)?.complete(allow)
        if (_pendingPairRequest.value?.requestId == requestId) {
            _pendingPairRequest.value = null
        }
    }

    fun onPlaybackChanged() {
        if (sessions.isEmpty()) return
        main.post {
            val frame = buildStateFrame(bumpSeq = true)
            broadcast(frame)
        }
    }

    fun onQueueChanged() {
        if (sessions.isEmpty()) return
        main.post {
            val qSeq = queueSeq.incrementAndGet()
            val q = snapshotQueueState().copy(seq = qSeq)
            val now = System.currentTimeMillis()
            broadcast(
                ConnectServerFrame(
                    type = ConnectProtocol.FRAME_QUEUE,
                    serverMs = now,
                    queue = q,
                ),
            )
            broadcast(buildStateFrame(bumpSeq = true))
        }
    }

    private fun startHeartbeat() {
        heartbeatJob?.cancel()
        heartbeatJob = scope.launch {
            while (isActive) {
                delay(HEARTBEAT_MS)
                if (sessions.isNotEmpty()) {
                    main.post {
                        if (sessions.isNotEmpty()) broadcast(buildStateFrame(bumpSeq = false))
                    }
                }
            }
        }
    }

    private suspend fun startKtorServer(
        port: Int,
    ): Pair<EmbeddedServer<CIOApplicationEngine, CIOApplicationEngine.Configuration>, Int> {
        // CIO also reports bind failures from its background server job. Keep that job
        // in a supervised scope so startSuspend can handle a collision without killing Android.
        val reportServerFailure = CoroutineExceptionHandler { _, error ->
            if (error !is BindException) Log.e(TAG, "Cross Control listener failed", error)
        }
        fun create(bindPort: Int) = scope.embeddedServer(
            CIO, host = "0.0.0.0", port = bindPort, parentCoroutineContext = reportServerFailure,
        ) {
            install(WebSockets) {
                pingPeriodMillis = 15_000L
                timeoutMillis = 30_000L
                maxFrameSize = MAX_WS_FRAME_BYTES
                masking = false
            }
            routing {
                get("/connect/info") {
                    val playback = kotlinx.coroutines.withContext(Dispatchers.Main) { snapshotPlaybackState(System.currentTimeMillis()) }
                    val info = ConnectHostInfo(
                        isPlaying = playback.isPlaying,
                        activeTrackTitle = playback.track?.title,
                        protocolVersion = ConnectProtocol.VERSION,
                        deviceId = deviceId,
                        deviceName = deviceName,
                        platform = "android",
                        port = boundPort,
                        pairedClientsCount = synchronized(pairedLock) { paired.size },
                    )
                    call.respondText(json.encodeToString(info), ContentType.Application.Json, HttpStatusCode.OK)
                }

                post("/connect/pair") {
                    val remoteHost = call.request.origin.remoteHost
                    val bodyText = runCatching { call.receiveText() }.getOrNull().orEmpty()
                    if (bodyText.length > MAX_HTTP_BODY_BYTES) {
                        call.respondText(
                            json.encodeToString(ConnectApiError("payload_too_large", "Request body is too large.")),
                            ContentType.Application.Json,
                            HttpStatusCode.PayloadTooLarge,
                        )
                        return@post
                    }
                    val request = runCatching { json.decodeFromString<ConnectPairRequest>(bodyText) }.getOrNull()
                    if (request == null || request.clientId.isBlank() || request.clientName.isBlank()) {
                        call.respondText(
                            json.encodeToString(ConnectApiError("invalid_request", "Missing clientId or clientName.")),
                            ContentType.Application.Json,
                            HttpStatusCode.BadRequest,
                        )
                        return@post
                    }

                    if (request.mode.equals(ConnectProtocol.PAIR_MODE_PROMPT, ignoreCase = true)) {
                        val reqId = UUID.randomUUID().toString()
                        val deferred = CompletableDeferred<Boolean>()
                        pendingApprovals[reqId] = deferred
                        _pendingPairRequest.value = AndroidPendingPairRequest(
                            requestId = reqId,
                            clientId = request.clientId.trim().take(128),
                            clientName = request.clientName.trim().take(80),
                            platform = request.platform.trim().take(32).ifBlank { "pc" },
                            remoteAddress = remoteHost,
                        )
                        val approved = try {
                            withTimeoutOrNull(PAIR_PROMPT_TIMEOUT_MS) { deferred.await() }
                        } finally {
                            pendingApprovals.remove(reqId)
                            if (_pendingPairRequest.value?.requestId == reqId) {
                                _pendingPairRequest.value = null
                            }
                        }
                        if (approved == null) {
                            call.respondText(
                                json.encodeToString(ConnectApiError("pair_timeout", "Pairing request timed out.")),
                                ContentType.Application.Json,
                                HttpStatusCode.RequestTimeout,
                            )
                            return@post
                        }
                        if (!approved) {
                            call.respondText(
                                json.encodeToString(ConnectApiError("pair_declined", "Pairing request was declined on Phone.")),
                                ContentType.Application.Json,
                                HttpStatusCode.Forbidden,
                            )
                            return@post
                        }
                    } else {
                        val submittedPin = request.pin.filter(Char::isDigit)
                        if (!constantTimeEquals(submittedPin, currentPin)) {
                            call.respondText(
                                json.encodeToString(ConnectApiError("invalid_pin", "Incorrect pairing PIN.")),
                                ContentType.Application.Json,
                                HttpStatusCode.Unauthorized,
                            )
                            return@post
                        }
                    }

                    val token = generateToken()
                    val entry = AndroidPairedPeer(
                        clientId = request.clientId.trim().take(128),
                        clientName = request.clientName.trim().take(80),
                        platform = request.platform.trim().take(32).ifBlank { "pc" },
                        token = token,
                    )
                    synchronized(pairedLock) {
                        paired[entry.clientId] = entry
                        savePairedClientsLocked()
                    }
                    val response = ConnectPairResponse(
                        token = token,
                        deviceId = deviceId,
                        deviceName = deviceName,
                        protocolVersion = ConnectProtocol.VERSION,
                    )
                    call.respondText(json.encodeToString(response), ContentType.Application.Json, HttpStatusCode.OK)
                }

                webSocket("/connect/ws") {
                    val authHeader = call.request.headers[HttpHeaders.Authorization].orEmpty()
                    val bearer = authHeader.takeIf { it.startsWith("Bearer ", ignoreCase = true) }
                        ?.substringAfter(' ')
                        ?.trim()
                        .orEmpty()
                    val pairedClient = authenticateToken(bearer)
                    val client = pairedClient ?: DesktopConnectController.reverseClient(bearer)
                    if (client == null) {
                        close(CloseReason(CloseReason.Codes.VIOLATED_POLICY, "unauthorized"))
                        return@webSocket
                    }
                    val receiverId = call.request.headers["X-BitChord-Receiver-Id"]
                    val receiverPort = call.request.headers["X-BitChord-Receiver-Port"]?.toIntOrNull()
                    if (pairedClient != null && receiverId != null && receiverPort != null) {
                        DesktopConnectController.rememberReturnRoute(client.clientId, receiverId, client.clientName,
                            call.request.origin.remoteHost, receiverPort, bearer)
                    }
                    val sessionId = UUID.randomUUID().toString()
                    val epoch = sessionEpochCounter.incrementAndGet()
                    val active = ActiveSession(
                        returnDeviceId = DesktopConnectController.returnDevice(client.clientId, receiverId, pairedClient == null, call.request.origin.remoteHost),
                        sessionId = sessionId,
                        sessionEpoch = epoch,
                        clientId = client.clientId,
                        clientName = client.clientName,
                        session = this,
                    )
                    val staleSessions = sessions.values.filter { it.clientId == client.clientId }
                    staleSessions.forEach { stale ->
                        sessions.remove(stale.sessionId)
                        CrossControlLog.record(
                            CrossControlLog.CAT_SESSION,
                            "Replaced stale session for ${client.clientName}",
                            sessionId = stale.sessionId,
                        )
                        scope.launch {
                            runCatching {
                                stale.session.close(CloseReason(CloseReason.Codes.GOING_AWAY, "session_replaced"))
                            }
                        }
                    }
                    sessions[sessionId] = active
                    _state.update { it.copy(connectedClientsCount = sessions.size, controllers = connectedControllers()) }
                    CrossControlLog.record(
                        CrossControlLog.CAT_CONNECTION,
                        "Inbound connection established from ${client.clientName}",
                        sessionId = sessionId,
                    )
                    try {
                        active.handoff.begin(active.returnDeviceId != null && DesktopConnectController.state.value.connectedDeviceId == active.returnDeviceId)
                        val welcome = snapshotWelcomeFrame(sessionId = sessionId, epoch = epoch).copy(
                            canReturnOutput = active.returnDeviceId != null,
                            controlsPeer = active.handoff.pending,
                        )
                        sendFrame(active, welcome)

                        for (frame in incoming) {
                            if (frame !is Frame.Text) continue
                            val text = frame.readText()
                            if (text.length > MAX_WS_FRAME_BYTES) continue
                            val message = runCatching { json.decodeFromString<ConnectClientFrame>(text) }.getOrNull()
                                ?: continue
                            handleClientMessage(active, message)
                        }
                    } catch (_: CancellationException) {
                        // Normal shutdown
                    } catch (e: Exception) {
                        Log.d(TAG, "ws session ended: ${e.message}")
                    } finally {
                        if (sessions.remove(sessionId, active)) {
                            _state.update { it.copy(connectedClientsCount = sessions.size, controllers = connectedControllers()) }
                            CrossControlLog.record(
                                CrossControlLog.CAT_SESSION,
                                "Inbound session closed for ${client.clientName}",
                                sessionId = sessionId,
                            )
                        }
                    }
                }
            }
        }

        suspend fun bind(bindPort: Int): Pair<EmbeddedServer<CIOApplicationEngine, CIOApplicationEngine.Configuration>, Int> {
            val listener = create(bindPort)
            try {
                listener.startSuspend(wait = false)
                return listener to listener.engine.resolvedConnectors().single().port
            } catch (error: Exception) {
                kotlinx.coroutines.withContext(kotlinx.coroutines.NonCancellable) {
                    runCatching { listener.stopSuspend(gracePeriodMillis = 0L, timeoutMillis = 500L) }
                }
                throw error
            }
        }
        return try {
            bind(port)
        } catch (_: BindException) {
            Log.i(TAG, "Cross Control port $port already in use; requesting an available port")
            bind(0)
        }
    }

    private suspend fun snapshotWelcomeFrame(sessionId: String, epoch: Long): ConnectServerFrame =
        kotlinx.coroutines.suspendCancellableCoroutine { cont ->
            main.post {
                val now = System.currentTimeMillis()
                val frame = ConnectServerFrame(
                    type = ConnectProtocol.FRAME_WELCOME,
                    deviceId = deviceId,
                    deviceName = deviceName,
                    serverMs = now,
                    state = snapshotPlaybackState(now, sessionId = sessionId, epoch = epoch),
                    queue = snapshotQueueState().copy(seq = queueSeq.get()),
                    sessionId = sessionId,
                    sessionEpoch = epoch,
                    protocolVersion = ConnectProtocol.VERSION,
                )
                cont.resumeWith(Result.success(frame))
            }
        }

    private suspend fun handleClientMessage(active: ActiveSession, message: ConnectClientFrame) {
        if (message.protocolVersion < ConnectProtocol.MIN_SUPPORTED_VERSION) {
            sendFrame(
                active,
                ConnectServerFrame(
                    type = ConnectProtocol.FRAME_ERROR,
                    error = "protocol_incompatible",
                    message = "Incompatible Cross Control protocol version.",
                    sessionId = active.sessionId,
                    sessionEpoch = active.sessionEpoch,
                ),
            )
            return
        }
        if (message.sessionId != null && message.sessionId != active.sessionId) return
        if (message.sessionEpoch != null && message.sessionEpoch != active.sessionEpoch) return

        when (message.type) {
            ConnectProtocol.FRAME_PING -> {
                sendFrame(
                    active,
                    ConnectServerFrame(
                        type = ConnectProtocol.FRAME_PONG,
                        clientMs = message.clientMs,
                        serverMs = System.currentTimeMillis(),
                        sessionId = active.sessionId,
                        sessionEpoch = active.sessionEpoch,
                    ),
                )
            }
            ConnectProtocol.FRAME_SYNC -> {
                main.post {
                    val now = System.currentTimeMillis()
                    val qFrame = ConnectServerFrame(
                        type = ConnectProtocol.FRAME_QUEUE,
                        serverMs = now,
                        queue = snapshotQueueState().copy(seq = queueSeq.get()),
                        sessionId = active.sessionId,
                        sessionEpoch = active.sessionEpoch,
                    )
                    val sFrame = buildStateFrame(bumpSeq = false, sessionId = active.sessionId, epoch = active.sessionEpoch)
                    scope.launch {
                        sendFrame(active, qFrame)
                        sendFrame(active, sFrame)
                    }
                }
            }
            ConnectProtocol.FRAME_CONTROL -> {
                if (!active.markCommandSeen(message.commandId)) return
                if (message.action == ConnectProtocol.ACTION_PLAY_ON_CONTROLLER) {
                    val peer = active.returnDeviceId
                    if (peer == null) {
                        sendFrame(active, ConnectServerFrame(type = ConnectProtocol.FRAME_ERROR, error = "no_return_route", commandId = message.commandId))
                    } else {
                        kotlinx.coroutines.withContext(Dispatchers.Main) { DesktopConnectController.connect(peer) }
                    }
                    return
                }
                if (!active.handoff.accepts(message.action, DesktopConnectController.remoteOutputSelected)) {
                    sendFrame(active, ConnectServerFrame(type = ConnectProtocol.FRAME_ERROR, error = "owner_changed", commandId = message.commandId))
                    return
                }
                if (message.action == ConnectProtocol.ACTION_CLAIM_OUTPUT) {
                    kotlinx.coroutines.withContext(Dispatchers.Main) { DesktopConnectController.takeLocalOwnership() }
                    return
                }
                val accepted = kotlinx.coroutines.withContext(Dispatchers.Main) {
                    val player = playerProvider?.invoke() ?: return@withContext false
                    handleControlMain(message)
                    when (message.action) {
                        ConnectProtocol.ACTION_PLAY -> player.playWhenReady
                        ConnectProtocol.ACTION_LOAD_QUEUE -> !message.tracks.isNullOrEmpty() && player.playWhenReady == (message.play != false)
                        ConnectProtocol.ACTION_PAUSE -> !player.playWhenReady
                        else -> true
                    }
                }
                if (!accepted) {
                    sendFrame(active, ConnectServerFrame(type = ConnectProtocol.FRAME_ERROR, error = "command_rejected",
                        message = "Phone playback could not apply the command.", commandId = message.commandId))
                    return
                }
                if (message.commandId != null) {
                    sendFrame(active, kotlinx.coroutines.withContext(Dispatchers.Main) {
                        buildStateFrame(true, active.sessionId, active.sessionEpoch).copy(commandId = message.commandId)
                    })
                }
                if (message.action == ConnectProtocol.ACTION_PAUSE && message.clientMs != null) {
                    sendFrame(
                        active,
                        ConnectServerFrame(
                            type = ConnectProtocol.FRAME_PAUSED,
                            clientMs = message.clientMs,
                            sessionId = active.sessionId,
                            sessionEpoch = active.sessionEpoch,
                            commandId = message.commandId,
                        ),
                    )
                }
            }
        }
    }

    private fun handleControlMain(message: ConnectClientFrame) {
        val player = playerProvider?.invoke() ?: return
        val action = message.action ?: return
        // Mutual exclusion: if phone was remotely controlling PC, drop PC control before playing on phone.
        if (action in setOf(
                ConnectProtocol.ACTION_PLAY,
                ConnectProtocol.ACTION_TOGGLE_PLAY_PAUSE,
                ConnectProtocol.ACTION_JUMP_TO,
            )
        ) {
            DesktopConnectController.takeLocalOwnership()
        }

        if (action == ConnectProtocol.ACTION_LOAD_QUEUE) CrossControlLog.record(CrossControlLog.CAT_OWNERSHIP, "Loading queue on phone, play=${message.play != false}")
        when (action) {
            ConnectProtocol.ACTION_PLAY -> {
                if (player.playbackState == Player.STATE_IDLE && player.mediaItemCount > 0) player.prepare()
                startPlayback?.invoke()
            }
            ConnectProtocol.ACTION_PAUSE, ConnectProtocol.ACTION_STOP -> player.pause()
            ConnectProtocol.ACTION_TOGGLE_PLAY_PAUSE -> {
                if (player.isPlaying || player.playWhenReady) player.pause() else {
                    if (player.playbackState == Player.STATE_IDLE && player.mediaItemCount > 0) player.prepare()
                    startPlayback?.invoke()
                }
            }
            ConnectProtocol.ACTION_SEEK -> message.positionMs?.let { player.seekTo(it.coerceAtLeast(0L)) }
            ConnectProtocol.ACTION_NEXT -> if (player.hasNextMediaItem()) player.seekToNextMediaItem()
            ConnectProtocol.ACTION_PREVIOUS -> {
                if (player.currentPosition > 10_000L) player.seekTo(0L)
                else if (player.hasPreviousMediaItem()) player.seekToPreviousMediaItem()
            }
            ConnectProtocol.ACTION_SET_VOLUME -> message.volume?.let { setMediaVolume(it.coerceIn(0f, 1f)) }
            ConnectProtocol.ACTION_SET_REPEAT -> message.repeatMode?.let { player.repeatMode = fromWireRepeat(it) }
            ConnectProtocol.ACTION_SET_SHUFFLE -> message.shuffle?.let { player.shuffleModeEnabled = it }
            ConnectProtocol.ACTION_LOAD_QUEUE -> {
                applyPhoneQueueHandoff(
                    message,
                    releaseController = DesktopConnectController::takeLocalOwnership,
                    replaceQueue = { tracks, index, position ->
                        player.setMediaItems(tracks.map { it.toAndroidSong().toMediaItem() }, index, position)
                        player.prepare()
                        message.repeatMode?.let { player.repeatMode = fromWireRepeat(it) }
                    },
                    setPlaying = { play -> if (play) startPlayback?.invoke() else player.pause() },
                )
            }
            ConnectProtocol.ACTION_JUMP_TO -> {
                val vid = message.videoId?.takeIf { it.isNotBlank() } ?: return
                val idx = message.index?.takeIf { it in 0 until player.mediaItemCount && player.getMediaItemAt(it).mediaId == vid }
                    ?: (0 until player.mediaItemCount).firstOrNull { player.getMediaItemAt(it).mediaId == vid }
                if (idx != null) {
                    player.seekTo(idx, (message.positionMs ?: 0L).coerceAtLeast(0L))
                    if (message.play != false) startPlayback?.invoke() else player.pause()
                }
            }
        }
        onPlaybackChanged()
    }

    private fun buildStateFrame(
        bumpSeq: Boolean,
        sessionId: String? = null,
        epoch: Long = sessionEpochCounter.get(),
    ): ConnectServerFrame {
        val now = System.currentTimeMillis()
        val seq = if (bumpSeq) stateSeq.incrementAndGet() else stateSeq.get()
        return ConnectServerFrame(
            type = ConnectProtocol.FRAME_STATE,
            serverMs = now,
            state = snapshotPlaybackState(now, sessionId = sessionId, epoch = epoch).copy(seq = seq),
            sessionId = sessionId,
            sessionEpoch = epoch,
        )
    }

    private fun snapshotPlaybackState(
        nowMs: Long,
        sessionId: String? = null,
        epoch: Long = sessionEpochCounter.get(),
    ): ConnectPlaybackState {
        val player = playerProvider?.invoke()
        val song = player?.currentMediaItem?.toSong()
        val track = song?.takeUnless(::isLocalOnlySong)?.toConnectTrack(
            player?.duration?.takeIf { it > 0L } ?: 0L,
        )
        val effectiveDur = (player?.duration?.takeIf { it > 0L } ?: track?.durationMs?.takeIf { it > 0L } ?: 0L)
        return ConnectPlaybackState(
            seq = stateSeq.get(),
            queueSeq = queueSeq.get(),
            queueIndex = player?.currentMediaItemIndex ?: -1,
            track = track,
            isPlaying = player?.isPlaying == true || player?.playWhenReady == true,
            isLoading = player?.playbackState == Player.STATE_BUFFERING,
            buffering = player?.playbackState == Player.STATE_BUFFERING,
            positionMs = player?.currentPosition?.coerceAtLeast(0L) ?: 0L,
            anchorMs = nowMs,
            durationMs = effectiveDur,
            volume = currentMediaVolume(),
            repeatMode = toWireRepeat(player?.repeatMode ?: Player.REPEAT_MODE_OFF),
            shuffle = player?.shuffleModeEnabled ?: false,
            sessionId = sessionId,
            sessionEpoch = epoch,
            ownerDeviceId = deviceId,
        )
    }

    private fun snapshotQueueState(): ConnectQueueState {
        val player = playerProvider?.invoke() ?: return ConnectQueueState()
        val count = player.mediaItemCount
        if (count == 0) return ConnectQueueState()
        val currentIdx = player.currentMediaItemIndex.coerceIn(0, count - 1)
        val start = (currentIdx - 10).coerceAtLeast(0)
        val end = (start + ConnectProtocol.MAX_QUEUE_ITEMS).coerceAtMost(count)
        val items = ArrayList<ConnectTrack>(end - start)
        var mappedIdx = -1
        for (i in start until end) {
            val song = player.getMediaItemAt(i).toSong()
            if (!isLocalOnlySong(song)) {
                if (i == currentIdx) mappedIdx = items.size
                items += song.toConnectTrack()
            }
        }
        return ConnectQueueState(index = mappedIdx, items = items)
    }

    private fun currentMediaVolume(): Float {
        val am = appContext?.getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return 1f
        val max = am.getStreamMaxVolume(AudioManager.STREAM_MUSIC).coerceAtLeast(1)
        return (am.getStreamVolume(AudioManager.STREAM_MUSIC).toFloat() / max.toFloat()).coerceIn(0f, 1f)
    }

    private fun setMediaVolume(fraction: Float) {
        val am = appContext?.getSystemService(Context.AUDIO_SERVICE) as? AudioManager ?: return
        val max = am.getStreamMaxVolume(AudioManager.STREAM_MUSIC).coerceAtLeast(1)
        val target = (fraction.coerceIn(0f, 1f) * max).roundToInt().coerceIn(0, max)
        am.setStreamVolume(AudioManager.STREAM_MUSIC, target, 0)
    }

    private fun broadcast(frame: ConnectServerFrame) {
        val encoded = json.encodeToString(frame)
        sessions.values.forEach { active ->
            scope.launch {
                active.sendMutex.withLock {
                    runCatching { active.session.send(Frame.Text(encoded)) }
                        .onFailure {
                            sessions.remove(active.sessionId)
                            _state.update { s -> s.copy(connectedClientsCount = sessions.size, controllers = connectedControllers()) }
                        }
                }
            }
        }
    }

    private suspend fun sendFrame(active: ActiveSession, frame: ConnectServerFrame) {
        val payload = json.encodeToString(frame)
        active.sendMutex.withLock {
            runCatching { active.session.send(Frame.Text(payload)) }
        }
    }

    private fun registerNsd(context: Context, port: Int) {
        val nsd = context.getSystemService(Context.NSD_SERVICE) as? NsdManager ?: return
        unregisterNsd()
        val info = NsdServiceInfo().apply {
            serviceName = "${deviceName.take(36)}-${deviceId.take(6)}"
            serviceType = ConnectProtocol.MDNS_SERVICE_TYPE
            setPort(port)
            setAttribute("id", deviceId)
            setAttribute("name", deviceName)
            setAttribute("platform", "android")
            setAttribute("v", ConnectProtocol.VERSION.toString())
        }
        val listener = object : NsdManager.RegistrationListener {
            override fun onServiceRegistered(serviceInfo: NsdServiceInfo) {}
            override fun onRegistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {
                Log.w(TAG, "NSD registration failed: $errorCode")
            }
            override fun onServiceUnregistered(serviceInfo: NsdServiceInfo) {}
            override fun onUnregistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {}
        }
        nsdRegistration = listener
        runCatching { nsd.registerService(info, NsdManager.PROTOCOL_DNS_SD, listener) }
    }

    private fun unregisterNsd() {
        val reg = nsdRegistration ?: return
        nsdRegistration = null
        val nsd = appContext?.getSystemService(Context.NSD_SERVICE) as? NsdManager ?: return
        runCatching { nsd.unregisterService(reg) }
    }

    private fun startUdpListener() {
        if (udpSocket != null) return
        val socket = runCatching {
            DatagramSocket(null).apply {
                reuseAddress = true
                broadcast = true
                bind(InetSocketAddress(ConnectProtocol.DISCOVERY_PORT))
            }
        }.onFailure {
            Log.w(TAG, "UDP discovery bind failed on :${ConnectProtocol.DISCOVERY_PORT}", it)
        }.getOrNull() ?: return
        udpSocket = socket
        udpJob = scope.launch {
            val buf = ByteArray(2048)
            while (isActive && !socket.isClosed) {
                val packet = DatagramPacket(buf, buf.size)
                val ok = runCatching { socket.receive(packet) }.isSuccess
                if (!ok) break
                val text = String(packet.data, packet.offset, packet.length, StandardCharsets.UTF_8)
                val msg = runCatching { json.decodeFromString<ConnectDiscoveryPacket>(text) }.getOrNull() ?: continue
                if (msg.deviceId == deviceId) continue
                if (msg.kind == ConnectProtocol.DISCOVERY_PROBE) {
                    val reply = ConnectDiscoveryPacket(
                        kind = ConnectProtocol.DISCOVERY_ANNOUNCE,
                        deviceId = deviceId,
                        deviceName = deviceName,
                        platform = "android",
                        port = boundPort,
                    )
                    val bytes = json.encodeToString(reply).toByteArray(StandardCharsets.UTF_8)
                    runCatching {
                        socket.send(DatagramPacket(bytes, bytes.size, packet.address, packet.port))
                    }
                }
            }
        }
    }

    private fun stopUdpListener() {
        udpJob?.cancel()
        udpJob = null
        runCatching { udpSocket?.close() }
        udpSocket = null
    }

    private fun authenticateToken(token: String): AndroidPairedPeer? {
        if (token.isBlank()) return null
        val list = synchronized(pairedLock) { paired.values.toList() }
        return list.firstOrNull { constantTimeEquals(it.token, token) }
    }

    private fun constantTimeEquals(a: String, b: String): Boolean {
        val ab = a.toByteArray(StandardCharsets.UTF_8)
        val bb = b.toByteArray(StandardCharsets.UTF_8)
        return ab.size == bb.size && MessageDigest.isEqual(ab, bb)
    }

    private fun generateToken(): String {
        val bytes = ByteArray(32)
        random.nextBytes(bytes)
        return bytes.joinToString("") { "%02x".format(it) }
    }

    private fun loadOrCreateDeviceId(): String {
        val store = prefs ?: return UUID.randomUUID().toString()
        val existing = store.getString(KEY_DEVICE_ID, null)?.trim()
        if (!existing.isNullOrEmpty()) return existing
        val created = UUID.randomUUID().toString()
        store.edit().putString(KEY_DEVICE_ID, created).apply()
        return created
    }

    private fun loadOrCreatePin(): String {
        val store = prefs ?: return "%06d".format(random.nextInt(1_000_000))
        val existing = store.getString(KEY_PIN, null)?.filter(Char::isDigit)
        if (!existing.isNullOrEmpty() && existing.length in 4..6) return existing
        val created = "%06d".format(random.nextInt(1_000_000))
        store.edit().putString(KEY_PIN, created).apply()
        return created
    }

    private fun loadPairedClients() {
        val raw = prefs?.getString(KEY_PAIRED_CLIENTS, null)?.trim().orEmpty()
        if (raw.isEmpty()) return
        val list = runCatching { json.decodeFromString<List<AndroidPairedPeer>>(raw) }.getOrDefault(emptyList())
        synchronized(pairedLock) {
            paired.clear()
            list.forEach { paired[it.clientId] = it }
        }
    }

    private fun savePairedClientsLocked() {
        val store = prefs ?: return
        runCatching {
            store.edit().putString(KEY_PAIRED_CLIENTS, json.encodeToString(paired.values.toList())).apply()
        }
    }

    private fun deviceDisplayName(): String {
        val model = Build.MODEL?.trim().orEmpty()
        val brand = Build.MANUFACTURER?.trim().orEmpty()
        return when {
            model.isBlank() -> "Android Phone"
            brand.isNotBlank() && !model.startsWith(brand, ignoreCase = true) ->
                "${brand.replaceFirstChar(Char::uppercase)} $model"
            else -> model
        }.take(60)
    }
}

/** Called on the player thread so releasing the old route finishes before queue replacement. */
internal fun applyPhoneQueueHandoff(
    message: ConnectClientFrame,
    releaseController: () -> Unit,
    replaceQueue: (List<ConnectTrack>, Int, Long) -> Unit,
    setPlaying: (Boolean) -> Unit,
) {
    val tracks = message.tracks.orEmpty().take(ConnectProtocol.MAX_QUEUE_ITEMS)
    if (tracks.isEmpty()) return
    releaseController()
    replaceQueue(tracks, (message.index ?: 0).coerceIn(tracks.indices), (message.positionMs ?: 0L).coerceAtLeast(0L))
    setPlaying(message.play != false)
}
