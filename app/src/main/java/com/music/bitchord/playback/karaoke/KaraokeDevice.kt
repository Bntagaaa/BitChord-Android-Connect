package com.music.bitchord.playback.karaoke

import android.content.Context
import android.content.SharedPreferences
import android.util.Log
import com.music.bitchord.playback.smart.AutomixModels
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

/**
 * Which Karaoke engine the user selected:
 * - [Engine.Vocals]: lightweight vocals-only separation using Automix's open-unmix vocal model.
 * - [Engine.Stems]: full 4-stem separation (vocals, drums, bass, instruments) using SCNet.
 *
 * No automatic hardware gating or speed benchmarking is performed; users choose freely
 * between the two modes from the 2-tab selector in Settings.
 */
object KaraokeDevice {
    enum class Verdict { Unknown, Capable, TooSlow }

    /** What Karaoke runs on: the four stems ([Stems]) or the vocals alone ([Vocals]). */
    enum class Engine { Stems, Vocals }

    private val _verdict = MutableStateFlow(Verdict.Capable)
    val verdict: StateFlow<Verdict> = _verdict.asStateFlow()

    private val _engine = MutableStateFlow(Engine.Vocals)
    val engine: StateFlow<Engine> = _engine.asStateFlow()

    /** [engine] is [Engine.Vocals], for the player's sliders and Settings' line. */
    private val _vocalsOnly = MutableStateFlow(true)
    val vocalsOnly: StateFlow<Boolean> = _vocalsOnly.asStateFlow()

    /** Karaoke can't run here at all: the analysis library the vocal model needs is missing. */
    private val _unsupported = MutableStateFlow(false)
    val unsupported: StateFlow<Boolean> = _unsupported.asStateFlow()

    /** Always true: manual mode lets the user run either engine regardless of device specs. */
    @Volatile var mayRun = true
        private set

    /** The threads the stem separator runs on. */
    @Volatile var stemThreads = THREADS
        private set

    private var prefs: SharedPreferences? = null

    fun install(context: Context) {
        val stored = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).also { prefs = it }
        val savedEngine = stored.getString(KEY_ENGINE, null)
            ?.let { name -> Engine.entries.firstOrNull { it.name == name } }
            ?: Engine.Vocals
        mayRun = true
        _verdict.value = Verdict.Capable
        _engine.value = savedEngine
        _vocalsOnly.value = savedEngine == Engine.Vocals
        _unsupported.value = false
        Log.i(TAG, "installed with manual engine $savedEngine on $stemThreads threads")
    }

    /** Manually switches between [Engine.Vocals] (Light) and [Engine.Stems] (Full). */
    fun setEngine(engine: Engine) {
        if (_engine.value == engine) return
        _engine.value = engine
        _vocalsOnly.value = engine == Engine.Vocals
        _unsupported.value = false
        prefs?.edit()?.putString(KEY_ENGINE, engine.name)?.apply()
        AutomixModels.refresh()
        Log.i(TAG, "engine switched manually to $engine")
    }

    /**
     * Logs a stem window's timing ([audioSeconds] prepared in [millis] on [threads]) for
     * diagnostics only. Always returns [Verdict.Capable] and never switches engines.
     */
    fun record(audioSeconds: Double, millis: Long, threads: Int): Verdict {
        val speed = audioSeconds * 1000.0 / millis.coerceAtLeast(1)
        Log.i(TAG, "separated ${"%.1f".format(audioSeconds)} s in $millis ms on $threads threads (${"%.2f".format(speed)}x)")
        return Verdict.Capable
    }

    /** The vocal model couldn't run here either (no analysis library): Karaoke is out of reach. */
    fun markUnsupported() {
        if (_unsupported.value) return
        Log.w(TAG, "the vocal model can't run here: Karaoke unsupported")
        _unsupported.value = true
    }

    private const val TAG = "KaraokeDevice"
    private const val PREFS = "karaoke_device"
    private const val KEY_ENGINE = "engine"

    const val THREADS = 2
    const val MORE_THREADS = 4
}
