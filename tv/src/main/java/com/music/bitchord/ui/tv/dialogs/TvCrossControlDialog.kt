package com.music.bitchord.ui.tv.dialogs

import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.Check
import androidx.compose.material.icons.rounded.Computer
import androidx.compose.material.icons.rounded.DeleteOutline
import androidx.compose.material.icons.rounded.Key
import androidx.compose.material.icons.rounded.PhoneAndroid
import androidx.compose.material.icons.rounded.Refresh
import androidx.compose.material.icons.rounded.Tv
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.music.bitchord.data.connect.ConnectProtocol
import com.music.bitchord.playback.connect.AndroidConnectHost
import com.music.bitchord.playback.connect.DesktopConnectController
import com.music.bitchord.ui.tv.auth.TvQrCodeView
import com.music.bitchord.ui.tv.components.TvActivityIndicator
import com.music.bitchord.ui.tv.components.TvDialog
import com.music.bitchord.ui.tv.components.TvDialogButton
import com.music.bitchord.ui.tv.components.TvListHeader
import com.music.bitchord.ui.tv.components.TvListRow
import com.music.bitchord.ui.tv.components.tvInitialFocus
import com.music.bitchord.ui.tv.theme.TvGlass
import com.music.bitchord.ui.tv.theme.TvType

private fun tvPeerIcon(name: String, platform: String) = when {
    platform.equals("tv", ignoreCase = true) ||
        platform.equals("android-tv", ignoreCase = true) ||
        name.contains("tv", ignoreCase = true) -> Icons.Rounded.Tv
    platform.equals("android", ignoreCase = true) -> Icons.Rounded.PhoneAndroid
    else -> Icons.Rounded.Computer
}

/**
 * Full-screen tvOS-style approval prompt shown over any TV screen (including Now Playing)
 * when a phone or PC asks for 1-tap Cross Control pairing with this TV.
 */
@Composable
fun TvConnectPairApprovalDialog() {
    val pending by AndroidConnectHost.pendingPairRequest.collectAsState()
    val req = pending ?: return
    val fpLine = req.clientFingerprint.takeIf { it.isNotBlank() }?.let { "\nDevice key: $it" }.orEmpty()

    TvDialog(
        title = "Cross Control Request",
        message = "${req.clientName} (${req.remoteAddress}) wants to connect to BitChord on this TV.$fpLine",
        width = 480.dp,
        onDismissRequest = { AndroidConnectHost.respondToPairRequest(req.requestId, allow = false) },
    ) {
        TvDialogButton(
            text = "Allow",
            onClick = { AndroidConnectHost.respondToPairRequest(req.requestId, allow = true) },
            initialFocus = true,
        )
        Spacer(modifier = Modifier.height(10.dp))
        TvDialogButton(
            text = "Decline",
            onClick = { AndroidConnectHost.respondToPairRequest(req.requestId, allow = false) },
            destructive = true,
        )
    }
}

/**
 * D-pad navigable Cross Control sheet for Android TV:
 * - Left pane: QR code, 6-digit Pairing PIN, LAN IP:port, and device key so phones/PCs can connect to this TV.
 * - Right pane: Active remote speaker handoff, discovered devices on the LAN, receiver toggle, and paired controllers.
 */
@Composable
fun TvCrossControlDialog(onDismiss: () -> Unit) {
    val context = LocalContext.current
    LaunchedEffect(Unit) {
        DesktopConnectController.ensureStarted(context)
        AndroidConnectHost.refreshLocalIp()
    }

    val state by DesktopConnectController.state.collectAsState()
    val hostState by AndroidConnectHost.state.collectAsState()
    var confirmForgetDeviceId by remember { mutableStateOf<String?>(null) }

    DisposableEffect(state.initialized) {
        val stop = if (state.initialized) DesktopConnectController.discover() else ({})
        onDispose(stop)
    }

    val pairLink = remember(
        hostState.localIp,
        hostState.running,
        hostState.port,
        hostState.pin,
        hostState.deviceId,
        hostState.deviceName,
        hostState.identityFingerprint,
    ) {
        AndroidConnectHost.buildPairingLink(hostState)
    }

    val formattedPin = if (hostState.pin.length == 6) {
        hostState.pin.chunked(3).joinToString(" ")
    } else {
        hostState.pin
    }

    TvDialog(
        title = "Cross Control",
        message = "Control playback between this TV, your phone, and BitChord Desktop over Wi-Fi or Tailscale.",
        width = 760.dp,
        onDismissRequest = onDismiss,
    ) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(28.dp),
            verticalAlignment = Alignment.Top,
        ) {
            // Left pane: TV receiver identity, QR pairing code, and 6-digit PIN.
            Column(
                modifier = Modifier
                    .width(230.dp)
                    .clip(RoundedCornerShape(16.dp))
                    .background(Color.White.copy(alpha = 0.06f))
                    .padding(18.dp),
                horizontalAlignment = Alignment.CenterHorizontally,
            ) {
                Text(
                    text = hostState.deviceName.ifBlank { "BitChord TV" },
                    style = TvType.Headline,
                    color = TvGlass.TextPrimary,
                    textAlign = TextAlign.Center,
                )
                Spacer(modifier = Modifier.height(6.dp))
                Text(
                    text = when {
                        !hostState.enabled -> "Receiver disabled"
                        hostState.running && hostState.connectedClientsCount > 0 ->
                            "Controlled by ${hostState.connectedClientsCount} device" +
                                if (hostState.connectedClientsCount > 1) "s" else ""
                        hostState.running -> "Ready on LAN"
                        else -> "Starting listener…"
                    },
                    style = TvType.Caption,
                    color = if (hostState.running) TvGlass.TextPrimary else TvGlass.TextSecondary,
                    textAlign = TextAlign.Center,
                )
                Spacer(modifier = Modifier.height(14.dp))
                Box(
                    modifier = Modifier
                        .size(156.dp)
                        .clip(RoundedCornerShape(13.dp))
                        .background(if (hostState.enabled) Color.White else Color.White.copy(alpha = 0.08f)),
                    contentAlignment = Alignment.Center,
                ) {
                    when {
                        !hostState.enabled -> Text(
                            text = "Off",
                            style = TvType.Title,
                            color = TvGlass.TextSecondary,
                        )
                        pairLink != null -> TvQrCodeView(content = pairLink, size = 146.dp)
                        else -> TvActivityIndicator(color = Color.Black)
                    }
                }
                if (hostState.enabled) {
                    Spacer(modifier = Modifier.height(12.dp))
                    Text(
                        text = "PAIRING PIN",
                        style = TvType.Caption,
                        color = TvGlass.TextTertiary,
                    )
                    Text(
                        text = formattedPin.ifBlank { "------" },
                        style = TvType.Title.copy(fontSize = 24.sp, fontWeight = FontWeight.Bold, letterSpacing = 2.sp),
                        color = TvGlass.TextPrimary,
                    )
                    hostState.localIp?.let { ip ->
                        Spacer(modifier = Modifier.height(4.dp))
                        Text(
                            text = "$ip:${hostState.port}",
                            style = TvType.Caption,
                            color = TvGlass.TextSecondary,
                        )
                    }
                    if (hostState.shortFingerprint.isNotBlank()) {
                        Spacer(modifier = Modifier.height(2.dp))
                        Text(
                            text = "Key: ${hostState.shortFingerprint}",
                            style = TvType.Caption,
                            color = TvGlass.TextTertiary,
                        )
                    }
                }
            }

            // Right pane: D-pad navigable controls.
            LazyColumn(
                modifier = Modifier
                    .weight(1f)
                    .heightIn(max = 360.dp),
                contentPadding = PaddingValues(vertical = 2.dp),
                verticalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                state.error?.let { err ->
                    item(key = "error") {
                        TvListRow(
                            title = "Dismiss Error",
                            subtitle = err,
                            destructive = true,
                            onClick = DesktopConnectController::clearError,
                        )
                    }
                }

                if (state.connected) {
                    item(key = "active-header") { TvListHeader("Active Speaker") }
                    item(key = "switch-back") {
                        TvListRow(
                            title = "Switch Playback Back to This TV",
                            subtitle = "Currently playing on ${state.connectedName ?: "remote device"}",
                            leadingIcon = Icons.Rounded.Tv,
                            onClick = { DesktopConnectController.disconnect(resumeHere = true) },
                            modifier = Modifier.tvInitialFocus(true),
                        )
                    }
                }

                item(key = "peers-header") { TvListHeader("Devices on Network") }
                if (state.devices.isEmpty()) {
                    item(key = "no-peers") {
                        TvListRow(
                            title = if (state.discovering) "Searching for BitChord devices…" else "No devices found yet",
                            subtitle = "Open BitChord on your phone or PC on the same Wi-Fi.",
                            leadingIcon = Icons.Rounded.Computer,
                            enabled = false,
                            onClick = {},
                        )
                    }
                } else {
                    items(state.devices, key = { "peer-${it.id}" }) { device ->
                        val status = when {
                            device.connecting -> "Connecting…"
                            device.connected -> "Connected"
                            device.paired && device.requiresRepair -> "Re-pair required"
                            device.paired && device.online -> "Paired"
                            device.paired -> "Saved"
                            else -> "Tap to Pair"
                        }
                        TvListRow(
                            title = device.name,
                            subtitle = "${device.host}:${device.port}",
                            value = status,
                            leadingIcon = tvPeerIcon(device.name, device.platform),
                            trailingIcon = if (device.connected) Icons.Rounded.Check else null,
                            onClick = {
                                DesktopConnectController.clearError()
                                when {
                                    device.connected -> DesktopConnectController.disconnect(resumeHere = true)
                                    device.paired && !device.requiresRepair -> DesktopConnectController.connect(device.id)
                                    else -> DesktopConnectController.pairWithPrompt(device.host, device.port)
                                }
                            },
                            modifier = Modifier.tvInitialFocus(!state.connected && device == state.devices.firstOrNull()),
                        )
                        if (device.paired && !device.connected) {
                            Spacer(modifier = Modifier.height(4.dp))
                            TvListRow(
                                title = if (confirmForgetDeviceId == device.id) {
                                    "Confirm Forget ${device.name}"
                                } else {
                                    "Forget ${device.name}"
                                },
                                leadingIcon = Icons.Rounded.DeleteOutline,
                                destructive = true,
                                onClick = {
                                    if (confirmForgetDeviceId == device.id) {
                                        DesktopConnectController.forgetDevice(device.id)
                                        confirmForgetDeviceId = null
                                    } else {
                                        confirmForgetDeviceId = device.id
                                    }
                                },
                            )
                        }
                    }
                }

                item(key = "receiver-header") { TvListHeader("This TV as Receiver") }
                item(key = "receiver-toggle") {
                    TvListRow(
                        title = "Allow Control from Phone & PC",
                        subtitle = "Encrypted Cross Control v${ConnectProtocol.VERSION}",
                        value = if (hostState.enabled) "On" else "Off",
                        leadingIcon = Icons.Rounded.Tv,
                        onClick = { AndroidConnectHost.setEnabled(!hostState.enabled) },
                        modifier = Modifier.tvInitialFocus(!state.connected && state.devices.isEmpty()),
                    )
                }
                if (hostState.enabled) {
                    item(key = "rotate-pin") {
                        TvListRow(
                            title = "Rotate Pairing PIN",
                            value = formattedPin,
                            leadingIcon = Icons.Rounded.Key,
                            onClick = { AndroidConnectHost.rotatePin() },
                        )
                    }
                    item(key = "auto-rotate") {
                        TvListRow(
                            title = "Auto-Rotate PIN After Pairing",
                            value = if (hostState.autoRotatePin) "On" else "Off",
                            leadingIcon = Icons.Rounded.Refresh,
                            onClick = { AndroidConnectHost.setAutoRotatePin(!hostState.autoRotatePin) },
                        )
                    }
                    if (hostState.pairedClients.isNotEmpty()) {
                        item(key = "paired-header") { TvListHeader("Paired Controllers") }
                        items(hostState.pairedClients, key = { "client-${it.clientId}" }) { client ->
                            TvListRow(
                                title = client.clientName,
                                subtitle = "Select to unpair (${client.platform})",
                                value = "Unpair",
                                leadingIcon = tvPeerIcon(client.clientName, client.platform),
                                destructive = true,
                                onClick = { AndroidConnectHost.revokeClient(client.clientId) },
                            )
                        }
                    }
                }
            }
        }

        Spacer(modifier = Modifier.height(20.dp))
        TvDialogButton(
            text = "Done",
            onClick = onDismiss,
            modifier = Modifier.width(240.dp),
        )
    }
}
