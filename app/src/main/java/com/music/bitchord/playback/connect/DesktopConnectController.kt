package com.music.bitchord.playback.connect

import android.content.Context
import android.content.SharedPreferences
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.util.Log
import com.music.bitchord.data.connect.ConnectApiError
import com.music.bitchord.data.connect.ConnectDiscoveryPacket
import com.music.bitchord.data.connect.ConnectFailureReason
import com.music.bitchord.data.connect.ConnectHostInfo
import com.music.bitchord.data.connect.ConnectPairLink
import com.music.bitchord.data.connect.ConnectPairRequest
import com.music.bitchord.data.connect.ConnectPairResponse
import com.music.bitchord.data.connect.ConnectProtocol
import com.music.bitchord.data.connect.CrossControlConnectionState
import com.music.bitchord.data.connect.CrossControlLog
import com.music.bitchord.playback.cast.CastController
import com.music.bitchord.wear.WearBridge
import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttp
import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.contentType
import io.ktor.http.isSuccess
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.NetworkInterface
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume

@Serializable
data class SavedDesktopDevice(
    val deviceId: String,
    val name: String,
    val host: String,
    val port: Int = ConnectProtocol.DEFAULT_PORT,
    val token: String,
    val lastConnectedMs: Long = 0L,
    val pairedClientId: String? = null,
)

/**
 * Discovery, pairing, and connection state for BitChord PC LAN Connect.
 *
 * Mirrors [CastController]'s role for desktop receivers on the same Wi-Fi (discovered via
 * Android's [NsdManager]) or reached manually by IP/Tailscale.
 */
object DesktopConnectController {
    private const val TAG = "BitChordConnect"
    private const val PREFS_NAME = "bitchord_desktop_connect"
    private const val KEY_CLIENT_ID = "client_id"
    private const val KEY_SAVED_DEVICES = "saved_devices_v1"
    private const val KEY_AUTO_RECONNECT = "auto_reconnect"

    private const val MAX_RECONNECT_ATTEMPTS = 5
    private val RECONNECT_BACKOFF_MS = longArrayOf(2_000L, 4_000L, 8_000L, 16_000L, 30_000L)

    data class Device(
        val id: String,
        val name: String,
        val host: String,
        val port: Int,
        val paired: Boolean,
        val online: Boolean,
        val connecting: Boolean,
        val connected: Boolean,
        val connectionState: CrossControlConnectionState = when {
            connected -> CrossControlConnectionState.CONNECTED
            connecting -> CrossControlConnectionState.CONNECTING
            else -> CrossControlConnectionState.DISCONNECTED
        },
        val failureReason: ConnectFailureReason = ConnectFailureReason.NONE,
    )

    data class State(
        val devices: List<Device> = emptyList(),
        val connectedDeviceId: String? = null,
        val connectedName: String? = null,
        val connectingDeviceId: String? = null,
        val connectionState: CrossControlConnectionState = CrossControlConnectionState.DISCONNECTED,
        val targetDeviceId: String? = null,
        val failureReason: ConnectFailureReason = ConnectFailureReason.NONE,
        val reconnectAttempt: Int = 0,
        val discovering: Boolean = false,
        val pairing: Boolean = false,
        val error: String? = null,
    ) {
        val connected: Boolean get() = connectionState == CrossControlConnectionState.CONNECTED && connectedDeviceId != null
        val connecting: Boolean get() = connectionState.isInProgress
    }

    private data class DiscoveredDesktop(
        val id: String,
        val name: String,
        val host: String,
        val port: Int,
        val serviceName: String,
    )

    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
        isLenient = true
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private val httpClient by lazy {
        HttpClient(OkHttp) {
            expectSuccess = false
            engine {
                config {
                    connectTimeout(5, TimeUnit.SECONDS)
                    readTimeout(8, TimeUnit.SECONDS)
                    writeTimeout(8, TimeUnit.SECONDS)
                }
            }
        }
    }

    private val _state = MutableStateFlow(State())
    val state: StateFlow<State> = _state.asStateFlow()

    /** The connected PC's volume, 0..1. */
    private val _volume = MutableStateFlow(1f)
    val volume: StateFlow<Float> = _volume.asStateFlow()

    private val _autoReconnect = MutableStateFlow(true)
    val autoReconnect: StateFlow<Boolean> = _autoReconnect.asStateFlow()

    private const val KEY_ROUTE = "last_remote_output"

    private fun rememberOutput(id: String?) {
        prefs?.edit()?.putString(KEY_ROUTE, id)?.apply()
    }

    fun onForeground() {
        val target = playback ?: return
        scope.launch(Dispatchers.Main) {
            if (playback !== target) return@launch
            try {
                AndroidConnectHost.checkListener()
                if (_state.value.connected) {
                    target.requestSync()
                } else {
                    probeSavedDevices()
                    restoreOutput()
                }
            } catch (error: RuntimeException) {
                reportStartupFailure(error)
            }
        }
    }

    internal fun reportStartupFailure(error: RuntimeException) {
        Log.w(TAG, "Cross Control initialization failed", error)
        _state.update { it.copy(error = "Cross Control could not start. Reopen the app to retry.") }
    }

    private fun restoreOutput(reachableId: String? = null) {
        val target = playback ?: return
        val id = prefs?.getString(KEY_ROUTE, null) ?: return
        if (reachableId != null && id != reachableId) return
        val restore = com.music.bitchord.data.connect.canRestoreRemoteOutput(
            id, _autoReconnect.value && !manualDisconnect, _state.value.connectionState,
            locallyBusy = !target.canAutoAttach() || CastController.state.value.casting || WearBridge.watchOutput.value.active,
            hasIncomingController = AndroidConnectHost.state.value.connectedClientsCount > 0,
        )
        if (!restore) return
        connect(id, isReconnect = true)
    }

    fun setAutoReconnect(enabled: Boolean) {
        _autoReconnect.value = enabled
        prefs?.edit()?.putBoolean(KEY_AUTO_RECONNECT, enabled)?.apply()
        if (!enabled) {
            reconnectJob?.cancel()
            reconnectJob = null
            if (_state.value.connectionState == CrossControlConnectionState.RECONNECTING) {
                _state.update {
                    it.copy(
                        connectingDeviceId = null,
                        connectionState = CrossControlConnectionState.DISCONNECTED,
                        reconnectAttempt = 0,
                    )
                }
                publishDevices()
            }
        }
    }

    private val lock = Any()
    private val savedDevices = LinkedHashMap<String, SavedDesktopDevice>()
    private val discoveredDevices = LinkedHashMap<String, DiscoveredDesktop>()

    @Volatile private var appContext: Context? = null
    @Volatile private var prefs: SharedPreferences? = null
    @Volatile private var playback: DesktopConnectPlayback? = null
    @Volatile private var started = false
    @Volatile private var manualDisconnect = false
    private var reconnectJob: kotlinx.coroutines.Job? = null
    private var probeLoopJob: kotlinx.coroutines.Job? = null

    fun ensureStarted(context: Context) {
        if (started) return
        synchronized(lock) {
            if (started) return
            val app = context.applicationContext
            appContext = app
            prefs = app.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            _autoReconnect.value = prefs?.getBoolean(KEY_AUTO_RECONNECT, true) ?: true
            loadSavedDevicesLocked()
            started = true
        }
        val manager = context.getSystemService(android.net.ConnectivityManager::class.java)
        try {
            manager?.registerDefaultNetworkCallback(object : android.net.ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: android.net.Network) = probeSavedDevices()
            })
        } catch (error: RuntimeException) {
            // Device policy or callback limits can prevent registration. Periodic probes still work.
            Log.w(TAG, "Network callback unavailable; using periodic discovery", error)
        }
        scope.launch {
            while (isActive) {
                if (playback != null && !_state.value.connected) probeSavedDevices()
                kotlinx.coroutines.delay(4000L)
            }
        }
        publishDevices()
    }

    fun attach(target: DesktopConnectPlayback) {
        playback = target
        onForeground()
    }

    fun detach(target: DesktopConnectPlayback) {
        if (playback !== target) return
        playback = null
        reconnectJob?.cancel()
        onDisconnected()
    }

    /**
     * Starts on-demand mDNS + UDP broadcast discovery for BitChord PCs while the picker dialog or
     * Connect settings screen is open. Returns a stop function to release listeners and locks.
     */
    fun discover(): () -> Unit {
        val app = appContext ?: return {}
        val nsd = app.getSystemService(Context.NSD_SERVICE) as? NsdManager
        val wifi = app.getSystemService(Context.WIFI_SERVICE) as? WifiManager
        val multicastLock = runCatching {
            wifi?.createMulticastLock("bitchord-connect-mdns")?.apply {
                setReferenceCounted(false)
                acquire()
            }
        }.getOrNull()

        val resolveQueue = Channel<NsdServiceInfo>(Channel.UNLIMITED)
        val resolverJob = if (nsd != null) {
            scope.launch {
                for (info in resolveQueue) {
                    val resolved = resolveServiceCompat(nsd, info) ?: continue
                    onServiceResolved(resolved)
                }
            }
        } else null

        val listener = object : NsdManager.DiscoveryListener {
            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {
                Log.w(TAG, "mDNS start discovery failed: $errorCode")
            }

            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {
                Log.w(TAG, "mDNS stop discovery failed: $errorCode")
            }

            override fun onDiscoveryStarted(serviceType: String) {
                _state.update { it.copy(discovering = true) }
            }

            override fun onDiscoveryStopped(serviceType: String) {}

            override fun onServiceFound(serviceInfo: NsdServiceInfo) {
                if (serviceInfo.serviceType.contains(ConnectProtocol.MDNS_SERVICE_TYPE)) {
                    resolveQueue.trySend(serviceInfo)
                }
            }

            override fun onServiceLost(serviceInfo: NsdServiceInfo) {
                synchronized(lock) {
                    val toRemove = discoveredDevices.entries
                        .filter { it.value.serviceName == serviceInfo.serviceName }
                        .map { it.key }
                    toRemove.forEach { discoveredDevices.remove(it) }
                }
                publishDevices()
            }
        }

        if (nsd != null) {
            runCatching {
                nsd.discoverServices(ConnectProtocol.MDNS_SERVICE_TYPE, NsdManager.PROTOCOL_DNS_SD, listener)
            }.onFailure {
                Log.w(TAG, "Unable to start mDNS discovery", it)
            }
        }

        // Fast UDP broadcast discovery fallback (works even when mDNS/NSD is blocked by router/firewall).
        val udpSocket = runCatching {
            DatagramSocket().apply {
                broadcast = true
                soTimeout = 1_500
            }
        }.getOrNull()
        val udpJob = scope.launch {
            _state.update { it.copy(discovering = true) }
            val myId = getOrCreateClientId()
            val myName = deviceDisplayName()
            val probe = ConnectDiscoveryPacket(
                kind = ConnectProtocol.DISCOVERY_PROBE,
                deviceId = myId,
                deviceName = myName,
                platform = "android",
                port = AndroidConnectHost.currentPort(),
            )
            val probeBytes = json.encodeToString(probe).toByteArray(StandardCharsets.UTF_8)
            val sock = udpSocket ?: return@launch
            // Send 2 quick probes spaced 400ms apart for reliability over Wi-Fi.
            launch {
                repeat(2) { attempt ->
                    for (addr in discoverBroadcastAddresses()) {
                        runCatching {
                            sock.send(DatagramPacket(probeBytes, probeBytes.size, addr, ConnectProtocol.DISCOVERY_PORT))
                        }
                    }
                    if (attempt == 0) kotlinx.coroutines.delay(400L)
                }
            }
            val buf = ByteArray(2048)
            while (isActive && !sock.isClosed) {
                val packet = DatagramPacket(buf, buf.size)
                val ok = runCatching { sock.receive(packet) }.isSuccess
                if (!ok) continue
                val text = String(packet.data, packet.offset, packet.length, StandardCharsets.UTF_8)
                val msg = runCatching { json.decodeFromString<ConnectDiscoveryPacket>(text) }.getOrNull() ?: continue
                if (msg.deviceId == myId) continue
                if (!msg.platform.equals("pc", ignoreCase = true)) continue
                val senderIp = packet.address?.hostAddress ?: continue
                val port = msg.port.takeIf { it in 1..65535 } ?: continue
                registerDiscoveredPeer(
                    id = msg.deviceId,
                    name = msg.deviceName.ifBlank { senderIp },
                    host = senderIp,
                    port = port,
                    serviceName = "udp-${msg.deviceId}",
                )
            }
        }

        probeSavedDevices()
        publishDevices()
        return {
            if (nsd != null) runCatching { nsd.stopServiceDiscovery(listener) }
            resolveQueue.close()
            resolverJob?.cancel()
            udpJob.cancel()
            runCatching { udpSocket?.close() }
            runCatching { if (multicastLock?.isHeld == true) multicastLock.release() }
            _state.update { it.copy(discovering = false) }
        }
    }

    /** Connects to an already-paired PC using its saved bearer token. */
    fun connect(deviceId: String, isReconnect: Boolean = false, reconnectAttempt: Int = 0) {
        val currentState = _state.value
        if (!isReconnect && (
                (currentState.connected && currentState.connectedDeviceId == deviceId) ||
                    (currentState.connectionState.isInProgress && currentState.targetDeviceId == deviceId)
                )
        ) {
            return
        }
        val saved = synchronized(lock) {
            val base = savedDevices[deviceId] ?: return
            val live = discoveredDevices[deviceId]
            if (live != null && (live.host != base.host || live.port != base.port || live.name != base.name)) {
                val updated = base.copy(host = live.host, port = live.port, name = live.name)
                savedDevices[deviceId] = updated
                persistSavedDevicesLocked()
                updated
            } else {
                base
            }
        }
        val target = playback
        if (target == null) {
            _state.update {
                it.copy(
                    connectionState = CrossControlConnectionState.FAILED,
                    failureReason = ConnectFailureReason.APP_CLOSED,
                    error = "Playback service is not ready yet. Try again in a moment.",
                )
            }
            return
        }
        if (!isReconnect) {
            rememberOutput(null)
            reconnectJob?.cancel()
            reconnectJob = null
        }
        manualDisconnect = false
        // One remote speaker at a time.
        if (CastController.state.value.casting) CastController.disconnect(resumeHere = false)
        if (WearBridge.watchOutput.value.active) WearBridge.leaveWatchOutput()

        _state.update {
            it.copy(
                connectingDeviceId = saved.deviceId,
                targetDeviceId = saved.deviceId,
                connectionState = if (isReconnect) CrossControlConnectionState.RECONNECTING else CrossControlConnectionState.CONNECTING,
                failureReason = ConnectFailureReason.NONE,
                reconnectAttempt = reconnectAttempt,
                error = null,
            )
        }
        publishDevices()
        CrossControlLog.record(
            if (isReconnect) CrossControlLog.CAT_RECONNECT else CrossControlLog.CAT_CONNECTION,
            "${if (isReconnect) "Reconnecting (attempt $reconnectAttempt)" else "Connecting"} to ${saved.name}",
        )
        target.connectTo(saved, isReconnect = isReconnect)
    }

    fun cancelConnect() {
        manualDisconnect = true
        rememberOutput(null)
        reconnectJob?.cancel()
        reconnectJob = null
        playback?.disconnect(resumeHere = false)
        _state.update {
            it.copy(
                connectedDeviceId = null,
                connectedName = null,
                connectingDeviceId = null,
                targetDeviceId = null,
                connectionState = CrossControlConnectionState.DISCONNECTED,
                failureReason = ConnectFailureReason.NONE,
                reconnectAttempt = 0,
                error = null,
            )
        }
        publishDevices()
    }

    /**
     * Requests 1-tap pairing with a discovered PC (shows an Allow/Decline popup on PC).
     */
    fun pairWithPrompt(host: String, port: Int) {
        val cleanHost = host.trim()
        if (cleanHost.isEmpty() || port !in 1..65535) {
            _state.update { it.copy(error = "Invalid PC host or port.") }
            return
        }
        _state.update { it.copy(pairing = true, error = null) }
        scope.launch {
            val result = performPair(cleanHost, port, pin = "", mode = ConnectProtocol.PAIR_MODE_PROMPT)
            result.onSuccess { saved ->
                synchronized(lock) {
                    savedDevices[saved.deviceId] = saved
                    persistSavedDevicesLocked()
                }
                _state.update { it.copy(pairing = false, error = null) }
                publishDevices()
                withContext(Dispatchers.Main) {
                    connect(saved.deviceId)
                }
            }.onFailure { err ->
                _state.update { it.copy(pairing = false, error = err.message ?: "Pairing failed") }
            }
        }
    }

    /**
     * Pairs with a PC at [host]:[port] using its 6-digit [pin], saves its bearer token, and
     * immediately connects.
     */
    fun pairAndConnect(host: String, port: Int, pin: String) {
        val cleanHost = host.trim()
        val cleanPin = pin.filter(Char::isDigit)
        if (cleanHost.isEmpty()) {
            _state.update { it.copy(error = "Enter the PC IP address or pairing link.") }
            return
        }
        if (port !in 1..65535) {
            _state.update { it.copy(error = "Invalid port number.") }
            return
        }
        if (cleanPin.length < 4) {
            _state.update { it.copy(error = "Enter the 6-digit PIN shown on BitChord PC.") }
            return
        }
        _state.update { it.copy(pairing = true, error = null) }
        scope.launch {
            val result = performPair(cleanHost, port, cleanPin, mode = ConnectProtocol.PAIR_MODE_PIN)
            result.onSuccess { saved ->
                synchronized(lock) {
                    savedDevices[saved.deviceId] = saved
                    persistSavedDevicesLocked()
                }
                _state.update { it.copy(pairing = false, error = null) }
                publishDevices()
                withContext(Dispatchers.Main) {
                    connect(saved.deviceId)
                }
            }.onFailure { err ->
                _state.update { it.copy(pairing = false, error = err.message ?: "Pairing failed") }
            }
        }
    }

    /** Parses a `bitchord-connect://pair?...` URI or `host[:port]` string and pairs with it. */
    fun pairFromManualInput(hostOrLink: String, portText: String, pinText: String) {
        val parsed = ConnectPairLink.parse(hostOrLink)
        if (parsed == null) {
            _state.update { it.copy(error = "Enter a valid IP address (e.g. 192.168.1.50) or pairing link.") }
            return
        }
        val port = if (hostOrLink.trim().startsWith("${ConnectProtocol.LINK_SCHEME}://", ignoreCase = true) ||
            hostOrLink.contains(':')
        ) {
            parsed.port
        } else {
            portText.trim().toIntOrNull()?.takeIf { it in 1..65535 } ?: parsed.port
        }
        val pin = pinText.filter(Char::isDigit).ifBlank { parsed.pin.orEmpty() }
        pairAndConnect(parsed.host, port, pin)
    }

    val remoteOutputSelected: Boolean get() = playback?.active == true
    internal val explicitlyDisconnected: Boolean get() = manualDisconnect

    internal fun takeLocalOwnership() {
        if (_state.value.run { connected || connecting } || playback?.active == true) {
            disconnect(resumeHere = false)
        } else {
            rememberOutput(null)
        }
    }

    fun selectLocalOutput() { playback?.selectLocalOutput() }

    fun disconnect(resumeHere: Boolean) {
        manualDisconnect = true
        rememberOutput(null)
        reconnectJob?.cancel()
        reconnectJob = null
        if (resumeHere && playback?.active == true) {
            playback?.disconnect(true)
            return
        }
        playback?.disconnect(resumeHere)
        _state.update {
            it.copy(
                connectedDeviceId = null,
                connectedName = null,
                connectingDeviceId = null,
                targetDeviceId = null,
                connectionState = CrossControlConnectionState.DISCONNECTED,
                failureReason = ConnectFailureReason.NONE,
                reconnectAttempt = 0,
                error = null,
            )
        }
        publishDevices()
    }

    fun forgetDevice(deviceId: String) {
        if (_state.value.connectedDeviceId == deviceId ||
            _state.value.connectingDeviceId == deviceId ||
            _state.value.targetDeviceId == deviceId
        ) {
            manualDisconnect = true
            rememberOutput(null)
            reconnectJob?.cancel()
            reconnectJob = null
            playback?.disconnect(resumeHere = false)
        }
        synchronized(lock) {
            savedDevices.remove(deviceId)
            persistSavedDevicesLocked()
        }
        _state.update {
            it.copy(
                connectedDeviceId = it.connectedDeviceId?.takeUnless { id -> id == deviceId },
                connectedName = if (it.connectedDeviceId == deviceId) null else it.connectedName,
                connectingDeviceId = it.connectingDeviceId?.takeUnless { id -> id == deviceId },
                targetDeviceId = it.targetDeviceId?.takeUnless { id -> id == deviceId },
                connectionState = if (it.connectedDeviceId == deviceId || it.targetDeviceId == deviceId) {
                    CrossControlConnectionState.DISCONNECTED
                } else it.connectionState,
            )
        }
        publishDevices()
    }

    // Derive a distinct bearer for the return connection from the original pairing secret.
    private fun reverseToken(token: String): String =
        java.security.MessageDigest.getInstance("SHA-256")
            .digest(("BitChord reverse route v1/" + token).toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }

    internal fun reverseClient(token: String): AndroidPairedPeer? = synchronized(lock) {
        savedDevices.values.firstOrNull { it.pairedClientId == null &&
            java.security.MessageDigest.isEqual(reverseToken(it.token).toByteArray(), token.toByteArray())
        }?.let { AndroidPairedPeer(it.deviceId, it.name, "pc", token) }
    }

    internal fun peerDisconnected() {
        manualDisconnect = true
        rememberOutput(null)
        reconnectJob?.cancel()
    }

    internal fun returnDevice(clientId: String, advertised: String?, reverse: Boolean, address: String): String? =
        synchronized(lock) {
            savedDevices.values.firstOrNull {
                if (reverse) {
                    it.deviceId == clientId
                } else if (advertised != null) {
                    it.deviceId == advertised && (it.pairedClientId == clientId || it.pairedClientId == null)
                } else {
                    it.pairedClientId == clientId
                }
            }?.deviceId
        }

    internal fun rememberReturnRoute(clientId: String, id: String, name: String, host: String, port: Int, token: String) {
        if (id.isBlank() || id.length > 128 || port !in 1..65535) return
        synchronized(lock) {
            val existing = savedDevices[id]
            val route = if (existing != null && existing.pairedClientId == null) {
                existing.copy(name = name.ifBlank { existing.name }, host = host, port = port)
            } else if (existing != null && existing.pairedClientId != clientId) {
                return
            } else {
                SavedDesktopDevice(id, name, host, port, reverseToken(token), pairedClientId = clientId)
            }
            if (existing?.copy(lastConnectedMs = 0L) == route.copy(lastConnectedMs = 0L)) return
            savedDevices[id] = route
            persistSavedDevicesLocked()
        }
        publishDevices()
    }

    internal fun onCommandError() { _state.update { it.copy(error = "PC could not apply the playback command.") } }

    fun clearError() {
        _state.update { it.copy(error = null) }
    }

    fun setVolume(level: Float) {
        val clamped = level.coerceIn(0f, 1f)
        _volume.value = clamped
        playback?.setVolume(clamped)
    }

    internal fun onConnectionState(deviceId: String, state: CrossControlConnectionState) {
        _state.update {
            if (it.targetDeviceId == deviceId || it.connectingDeviceId == deviceId) {
                it.copy(connectionState = state)
            } else it
        }
        publishDevices()
    }

    internal fun onConnected(device: SavedDesktopDevice, liveName: String?) {
        rememberOutput(device.deviceId)
        CrossControlLog.record(CrossControlLog.CAT_OWNERSHIP, "PC is the selected playback output")
        val resolvedName = liveName?.takeIf { it.isNotBlank() } ?: device.name
        synchronized(lock) {
            savedDevices[device.deviceId] = device.copy(
                name = resolvedName,
                lastConnectedMs = System.currentTimeMillis(),
            )
            persistSavedDevicesLocked()
        }
        _state.update {
            it.copy(
                connectedDeviceId = device.deviceId,
                connectedName = resolvedName,
                connectingDeviceId = null,
                targetDeviceId = device.deviceId,
                connectionState = CrossControlConnectionState.CONNECTED,
                failureReason = ConnectFailureReason.NONE,
                reconnectAttempt = 0,
                error = null,
            )
        }
        publishDevices()
        CrossControlLog.record(CrossControlLog.CAT_CONNECTION, "Connected to $resolvedName")
    }

    internal fun onDisconnected(
        errorMessage: String? = null,
        unauthorizedDeviceId: String? = null,
        failureReason: ConnectFailureReason = ConnectFailureReason.NONE,
        canReconnectDeviceId: String? = null,
    ) {
        if (unauthorizedDeviceId != null) {
            synchronized(lock) {
                savedDevices.remove(unauthorizedDeviceId)
                persistSavedDevicesLocked()
            }
        }
        val current = _state.value
        val nextAttempt = current.reconnectAttempt + 1
        val shouldReconnect = !manualDisconnect &&
            _autoReconnect.value &&
            unauthorizedDeviceId == null &&
            canReconnectDeviceId != null &&
            nextAttempt <= MAX_RECONNECT_ATTEMPTS

        if (shouldReconnect) {
            _state.update {
                it.copy(
                    connectedDeviceId = null,
                    connectedName = null,
                    connectingDeviceId = canReconnectDeviceId,
                    targetDeviceId = canReconnectDeviceId,
                    connectionState = CrossControlConnectionState.RECONNECTING,
                    failureReason = failureReason,
                    reconnectAttempt = nextAttempt,
                    error = null,
                )
            }
            publishDevices()
            val baseDelay = RECONNECT_BACKOFF_MS[(nextAttempt - 1).coerceIn(0, RECONNECT_BACKOFF_MS.lastIndex)]
            val jitter = (Math.random() * 600.0).toLong()
            val delayMs = baseDelay + jitter
            CrossControlLog.record(
                CrossControlLog.CAT_RECONNECT,
                "Recovery attempt $nextAttempt/$MAX_RECONNECT_ATTEMPTS scheduled in ${delayMs}ms",
            )
            reconnectJob?.cancel()
            reconnectJob = scope.launch {
                kotlinx.coroutines.delay(delayMs)
                if (manualDisconnect) return@launch
                withContext(Dispatchers.Main) {
                    connect(canReconnectDeviceId!!, isReconnect = true, reconnectAttempt = nextAttempt)
                }
            }
            return
        }

        val finalState = if (!manualDisconnect && failureReason != ConnectFailureReason.NONE) {
            CrossControlConnectionState.FAILED
        } else {
            CrossControlConnectionState.DISCONNECTED
        }
        _state.update {
            it.copy(
                connectedDeviceId = null,
                connectedName = null,
                connectingDeviceId = null,
                targetDeviceId = if (finalState == CrossControlConnectionState.FAILED) it.targetDeviceId else null,
                connectionState = finalState,
                failureReason = if (manualDisconnect) ConnectFailureReason.NONE else failureReason,
                reconnectAttempt = 0,
                error = if (manualDisconnect) null else errorMessage,
            )
        }
        publishDevices()
    }

    internal fun onRemoteVolume(level: Float) {
        _volume.value = level.coerceIn(0f, 1f)
    }

    private suspend fun performPair(
        host: String,
        port: Int,
        pin: String,
        mode: String = ConnectProtocol.PAIR_MODE_PIN,
    ): Result<SavedDesktopDevice> = runCatching {
        val clientId = getOrCreateClientId()
        val clientName = deviceDisplayName()
        val requestBody = ConnectPairRequest(
            pin = pin,
            clientId = clientId,
            clientName = clientName,
            platform = "android",
            mode = mode,
            clientPort = AndroidConnectHost.currentPort(),
        )
        val response = httpClient.post("http://$host:$port/connect/pair") {
            contentType(ContentType.Application.Json)
            setBody(json.encodeToString(requestBody))
        }
        val text = response.bodyAsText()
        if (!response.status.isSuccess()) {
            val apiErr = runCatching { json.decodeFromString<ConnectApiError>(text) }.getOrNull()
            throw IllegalStateException(
                apiErr?.message?.takeIf { it.isNotBlank() }
                    ?: "Pairing rejected (HTTP ${response.status.value})",
            )
        }
        val paired = json.decodeFromString<ConnectPairResponse>(text)
        SavedDesktopDevice(
            deviceId = paired.deviceId,
            name = paired.deviceName.ifBlank { host },
            host = host,
            port = port,
            token = paired.token,
            lastConnectedMs = System.currentTimeMillis(),
        )
    }

    private suspend fun onServiceResolved(info: NsdServiceInfo) {
        val host = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            info.hostAddresses.firstOrNull { it is Inet4Address && !it.isLoopbackAddress }?.hostAddress
                ?: info.hostAddresses.firstOrNull { !it.isLoopbackAddress }?.hostAddress
        } else {
            @Suppress("DEPRECATION")
            info.host?.hostAddress
        } ?: return
        val port = info.port.takeIf { it in 1..65535 } ?: return
        val attrs = runCatching { info.attributes }.getOrDefault(emptyMap())
        val platform = attrs["platform"]?.decodeToString()?.trim().orEmpty()
        if (platform.isNotEmpty() && !platform.equals("pc", ignoreCase = true)) return
        var id = attrs["id"]?.decodeToString()?.trim().orEmpty()
        var name = attrs["name"]?.decodeToString()?.trim().orEmpty()

        // Fallback to HTTP /connect/info if TXT records were stripped by the router.
        if (id.isEmpty() || name.isEmpty()) {
            val hostInfo = runCatching {
                val res = httpClient.get("http://$host:$port/connect/info")
                if (res.status.isSuccess()) json.decodeFromString<ConnectHostInfo>(res.bodyAsText()) else null
            }.getOrNull()
            if (hostInfo != null) {
                if (!hostInfo.platform.equals("pc", ignoreCase = true)) return
                id = hostInfo.deviceId
                name = hostInfo.deviceName
            }
        }
        if (id.isEmpty()) id = "$host:$port"
        if (name.isEmpty()) name = info.serviceName

        registerDiscoveredPeer(id = id, name = name, host = host, port = port, serviceName = info.serviceName)
    }

    private fun registerDiscoveredPeer(
        id: String,
        name: String,
        host: String,
        port: Int,
        serviceName: String,
    ) {
        synchronized(lock) {
            discoveredDevices[id] = DiscoveredDesktop(
                id = id,
                name = name,
                host = host,
                port = port,
                serviceName = serviceName,
            )
            // Keep saved host/port fresh when the PC gets a new DHCP IP on the same Wi-Fi.
            savedDevices[id]?.let { existing ->
                if (existing.host != host || existing.port != port || existing.name != name) {
                    savedDevices[id] = existing.copy(host = host, port = port, name = name)
                    persistSavedDevicesLocked()
                }
            }
        }
        publishDevices()
    }

    // Only the serialized probe modifies this set. A peer coming online after retry exhaustion
    // gets one recovery attempt, even if the controller window stayed open.
    private val reachablePeers = mutableSetOf<String>()
    private val probing = java.util.concurrent.atomic.AtomicBoolean()

    private fun probeSavedDevices() {
        val snapshot = synchronized(lock) { savedDevices.values.toList() }
        if (snapshot.isEmpty() || !probing.compareAndSet(false, true)) return
        scope.launch {
            for (saved in snapshot) {
                val online = runCatching {
                    val res = kotlinx.coroutines.withTimeout(3500L) { httpClient.get("http://${saved.host}:${saved.port}/connect/info") }
                    if (res.status.isSuccess()) {
                        val info = json.decodeFromString<ConnectHostInfo>(res.bodyAsText())
                        if (info.deviceId != saved.deviceId) return@runCatching false
                        if (info.platform.equals("pc", ignoreCase = true)) {
                            registerDiscoveredPeer(
                                id = info.deviceId,
                                name = info.deviceName.ifBlank { saved.name },
                                host = saved.host,
                                port = saved.port,
                                serviceName = "saved-${info.deviceId}",
                            )
                        }
                        true
                    } else false
                }.getOrDefault(false)
                if (!online) reachablePeers.remove(saved.deviceId)
                else if (reachablePeers.add(saved.deviceId)) {
                    kotlinx.coroutines.withContext(Dispatchers.Main) { restoreOutput(saved.deviceId) }
                }
            }
        }.invokeOnCompletion { probing.set(false) }
    }

    private fun discoverBroadcastAddresses(): List<InetAddress> = runCatching {
        val result = linkedSetOf<InetAddress>()
        val ifaces = NetworkInterface.getNetworkInterfaces() ?: return emptyList()
        while (ifaces.hasMoreElements()) {
            val iface = ifaces.nextElement()
            if (!iface.isUp || iface.isLoopback) continue
            for (ifa in iface.interfaceAddresses) {
                val bcast = ifa.broadcast
                if (bcast is Inet4Address && !bcast.isLoopbackAddress) {
                    result += bcast
                }
            }
        }
        result += InetAddress.getByName("255.255.255.255")
        result.toList()
    }.getOrDefault(listOf(InetAddress.getByName("255.255.255.255")))

    private suspend fun resolveServiceCompat(nsd: NsdManager, info: NsdServiceInfo): NsdServiceInfo? =
        withTimeoutOrNull(4_000L) {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
                suspendCancellableCoroutine { cont ->
                    val executor = Executors.newSingleThreadExecutor()
                    val callback = object : NsdManager.ServiceInfoCallback {
                        override fun onServiceInfoCallbackRegistrationFailed(errorCode: Int) {
                            if (cont.isActive) cont.resume(null)
                        }

                        override fun onServiceUpdated(serviceInfo: NsdServiceInfo) {
                            runCatching { nsd.unregisterServiceInfoCallback(this) }
                            if (cont.isActive) cont.resume(serviceInfo)
                        }

                        override fun onServiceLost() {}

                        override fun onServiceInfoCallbackUnregistered() {
                            executor.shutdown()
                        }
                    }
                    try {
                        nsd.registerServiceInfoCallback(info, executor, callback)
                        cont.invokeOnCancellation {
                            runCatching { nsd.unregisterServiceInfoCallback(callback) }
                            executor.shutdown()
                        }
                    } catch (e: Exception) {
                        Log.w(TAG, "registerServiceInfoCallback failed", e)
                        executor.shutdown()
                        if (cont.isActive) cont.resume(null)
                    }
                }
            } else {
                suspendCancellableCoroutine { cont ->
                    try {
                        @Suppress("DEPRECATION")
                        nsd.resolveService(
                            info,
                            object : NsdManager.ResolveListener {
                                override fun onResolveFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {
                                    if (cont.isActive) cont.resume(null)
                                }

                                override fun onServiceResolved(serviceInfo: NsdServiceInfo) {
                                    if (cont.isActive) cont.resume(serviceInfo)
                                }
                            },
                        )
                    } catch (e: Exception) {
                        Log.w(TAG, "resolveService failed", e)
                        if (cont.isActive) cont.resume(null)
                    }
                }
            }
        }

    private fun publishDevices() {
        val currentState = _state.value
        fun deviceState(id: String): Pair<CrossControlConnectionState, ConnectFailureReason> = when {
            currentState.connectedDeviceId == id -> CrossControlConnectionState.CONNECTED to ConnectFailureReason.NONE
            currentState.targetDeviceId == id -> currentState.connectionState to currentState.failureReason
            currentState.connectingDeviceId == id -> CrossControlConnectionState.CONNECTING to ConnectFailureReason.NONE
            else -> CrossControlConnectionState.DISCONNECTED to ConnectFailureReason.NONE
        }
        val merged = synchronized(lock) {
            val byId = LinkedHashMap<String, Device>()
            for (d in discoveredDevices.values) {
                val saved = savedDevices[d.id]
                val (connState, failReason) = deviceState(d.id)
                byId[d.id] = Device(
                    id = d.id,
                    name = d.name,
                    host = d.host,
                    port = d.port,
                    paired = saved != null,
                    online = true,
                    connecting = connState.isInProgress,
                    connected = connState == CrossControlConnectionState.CONNECTED,
                    connectionState = connState,
                    failureReason = failReason,
                )
            }
            for (s in savedDevices.values) {
                if (s.deviceId !in byId) {
                    val (connState, failReason) = deviceState(s.deviceId)
                    byId[s.deviceId] = Device(
                        id = s.deviceId,
                        name = s.name,
                        host = s.host,
                        port = s.port,
                        paired = true,
                        online = connState == CrossControlConnectionState.CONNECTED,
                        connecting = connState.isInProgress,
                        connected = connState == CrossControlConnectionState.CONNECTED,
                        connectionState = connState,
                        failureReason = failReason,
                    )
                }
            }
            byId.values.sortedWith(
                compareByDescending<Device> { it.connected }
                    .thenByDescending { it.online }
                    .thenByDescending { it.paired }
                    .thenBy { it.name.lowercase() },
            )
        }
        _state.update { it.copy(devices = merged) }
    }

    private fun getOrCreateClientId(): String {
        val store = prefs ?: return UUID.randomUUID().toString()
        val existing = store.getString(KEY_CLIENT_ID, null)?.trim()
        if (!existing.isNullOrEmpty()) return existing
        val created = UUID.randomUUID().toString()
        store.edit().putString(KEY_CLIENT_ID, created).apply()
        return created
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

    private fun loadSavedDevicesLocked() {
        val raw = prefs?.getString(KEY_SAVED_DEVICES, null)?.trim().orEmpty()
        if (raw.isEmpty()) return
        val list = runCatching { json.decodeFromString<List<SavedDesktopDevice>>(raw) }.getOrDefault(emptyList())
        savedDevices.clear()
        list.forEach { savedDevices[it.deviceId] = it }
    }

    private fun persistSavedDevicesLocked() {
        val store = prefs ?: return
        runCatching {
            store.edit().putString(KEY_SAVED_DEVICES, json.encodeToString(savedDevices.values.toList())).apply()
        }
    }
}
