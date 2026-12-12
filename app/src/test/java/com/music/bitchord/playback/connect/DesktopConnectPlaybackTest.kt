package com.music.bitchord.playback.connect

import androidx.media3.common.Player
import com.music.bitchord.data.connect.ConnectProtocol
import com.music.bitchord.data.connect.ConnectTrack
import com.music.bitchord.data.model.QueueTier
import com.music.bitchord.data.model.Song
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.isLocalOnlySong
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.toAndroidSong
import com.music.bitchord.playback.connect.DesktopConnectPlayback.Companion.toConnectTrack
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class DesktopConnectPlaybackTest {

    @Test
    fun incomingHandoffReleasesTheOldControllerBeforeStartingThePhone() {
        val tracks = listOf(ConnectTrack(videoId = "a", title = "Song A"), ConnectTrack(videoId = "b", title = "Song B"))
        repeat(20) { cycle ->
            var remoteActive = true
            var playing = false
            var playWhenReady = false
            val frame = com.music.bitchord.data.connect.ConnectClientFrame.control(
                ConnectProtocol.ACTION_LOAD_QUEUE, tracks = tracks, index = cycle % 2, positionMs = 45000L, play = true,
            )
            applyPhoneQueueHandoff(frame,
                releaseController = { remoteActive = false; playing = false },
                replaceQueue = { received, index, position ->
                    assertFalse(remoteActive)
                    assertEquals(tracks, received)
                    assertEquals(cycle % 2, index)
                    assertEquals(45000L, position)
                },
                setPlaying = { requested ->
                    playWhenReady = requested
                    playing = requested && !remoteActive
                },
            )
            assertTrue(playWhenReady)
            assertTrue(playing)
        }
    }

    @Test
    fun reopeningOnlyRestoresTheSelectedIdleRoute() {
        val disconnected = com.music.bitchord.data.connect.CrossControlConnectionState.DISCONNECTED
        fun restore(id: String? = "selected", enabled: Boolean = true, busy: Boolean = false, incoming: Boolean = false) =
            com.music.bitchord.data.connect.canRestoreRemoteOutput(id, enabled, disconnected, busy, incoming)
        assertTrue(restore())
        assertFalse(restore(id = null))
        assertFalse(restore(enabled = false))
        assertFalse(restore(busy = true))
        assertFalse(restore(incoming = true))
        assertFalse(com.music.bitchord.data.connect.canRestoreRemoteOutput(
            "selected", true, com.music.bitchord.data.connect.CrossControlConnectionState.CONNECTING, false, false,
        ))
    }

    @Test
    fun brokenSocketInvalidatesRouteBeforeTheCommandReturns() = kotlinx.coroutines.runBlocking {
        for (action in listOf("play", "pause", "seek")) {
            var connected = true
            com.music.bitchord.data.connect.sendOnSession(
                send = { throw java.io.IOException("closed during $action") },
                onFailure = { connected = false },
            )
            assertFalse(connected)
        }
    }

    @Test
    fun queueLoadKeepsPlayIntentWhileReceiverBuffers() {
        val intent = RemotePlayIntent()
        intent.wanted = true
        intent.update(playing = false, buffering = true)
        assertTrue(intent.wanted)
        assertTrue(intent.isPlaying(active = true))
        assertFalse(intent.isPlaying(active = false))
        intent.update(playing = false, buffering = false)
        assertFalse(intent.isPlaying(active = true))
    }

    @Test
    fun localResumeRequiresFlushedPauseAndClosedSocket() = kotlinx.coroutines.runBlocking {
        val events = mutableListOf<String>()
        suspend fun transfer(receipt: Boolean) {
            val confirmed = com.music.bitchord.data.connect.confirmHandoff(
                pauseAndFlush = {
                    events += "pause"
                    check(receipt)
                    events += "flushed"
                },
                close = { events += "closed" },
            )
            if (confirmed) events += "local play"
        }
        transfer(false)
        transfer(true)
        assertEquals(listOf("pause", "pause", "flushed", "closed", "local play"), events)
    }

    @Test
    fun trackConversionRoundTripsMetadata() {
        val song = Song(
            videoId = "dQw4w9WgXcQ",
            title = "Never Gonna Give You Up",
            artist = "Rick Astley",
            albumName = "Whenever You Need Somebody",
            thumbnailUrl = "https://example.com/art.jpg",
            durationText = "3:33",
            isVideo = true,
            queueTier = QueueTier.AUTOPLAY,
        )
        val wire = song.toConnectTrack()
        assertEquals("dQw4w9WgXcQ", wire.videoId)
        assertEquals(213_000L, wire.durationMs)
        assertTrue(wire.isVideo)
        assertTrue(wire.fromAutoplay)

        val restored = wire.toAndroidSong()
        assertEquals(song.videoId, restored.videoId)
        assertEquals(song.title, restored.title)
        assertEquals(song.artist, restored.artist)
        assertEquals("3:33", restored.durationText)
        assertEquals(QueueTier.AUTOPLAY, restored.queueTier)
    }

    @Test
    fun localOnlySongsAreDetected() {
        val localFile = Song(
            videoId = "local:1234",
            title = "Voice Memo",
            artist = "Unknown",
            thumbnailUrl = null,
            localUri = "content://media/external/audio/media/1234",
        )
        val downloadedYoutube = Song(
            videoId = "dQw4w9WgXcQ",
            title = "Downloaded Song",
            artist = "Artist",
            thumbnailUrl = null,
            localPath = "/data/downloads/dQw4w9WgXcQ.m4a",
        )
        assertTrue(isLocalOnlySong(localFile))
        assertFalse(isLocalOnlySong(downloadedYoutube))
    }

    @Test
    fun repeatModeMapsToWireProtocol() {
        assertEquals(ConnectProtocol.REPEAT_OFF, DesktopConnectPlayback.toWireRepeat(Player.REPEAT_MODE_OFF))
        assertEquals(ConnectProtocol.REPEAT_ONE, DesktopConnectPlayback.toWireRepeat(Player.REPEAT_MODE_ONE))
        assertEquals(ConnectProtocol.REPEAT_ALL, DesktopConnectPlayback.toWireRepeat(Player.REPEAT_MODE_ALL))
    }
}
