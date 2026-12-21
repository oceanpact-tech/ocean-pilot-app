package dji.sampleV5.aircraft.videostreaming

import android.content.Context
import android.media.MediaCodec
import android.media.MediaFormat
import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import android.util.Log
import android.view.Surface
import com.pedro.common.VideoCodec
import com.pedro.common.frame.MediaFrame
import com.pedro.encoder.video.FormatVideoEncoder
import com.pedro.encoder.video.GetVideoData
import com.pedro.encoder.video.VideoEncoder
import com.pedro.srt.mpeg2ts.MpegTsPacketizer
import com.pedro.srt.mpeg2ts.packets.H264Packet
import com.pedro.srt.mpeg2ts.psi.PsiManager
import com.pedro.srt.mpeg2ts.service.Mpeg2TsService
import com.pedro.srt.utils.chunkPackets
import com.pedro.srt.utils.toCodec
import io.github.thibaultbee.srtdroid.core.Srt
import io.github.thibaultbee.srtdroid.core.enums.SockOpt
import io.github.thibaultbee.srtdroid.core.enums.SockStatus
import io.github.thibaultbee.srtdroid.core.enums.Transtype
import io.github.thibaultbee.srtdroid.core.models.SrtSocket
import io.github.thibaultbee.srtdroid.core.models.Stats
import kotlinx.coroutines.runBlocking
import org.json.JSONArray
import org.json.JSONObject
import java.net.URI
import java.nio.ByteBuffer
import java.util.ArrayDeque
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * Stream parameters. Every value is explicit: nothing is left to a library default, so the
 * value sent in the SRT handshake is always the one logged and reported.
 *
 * [kbps] / [fps] null = take them from the [VideoStreamConfig] preset.
 */
data class SrtParams(
    val kbps: Int? = null,
    val fps: Int? = null,
    val iframeSec: Int = DEFAULT_IFRAME_SEC,
    /** SRTO_LATENCY in milliseconds (sets both RCVLATENCY and PEERLATENCY). */
    val latencyMs: Int = DEFAULT_LATENCY_MS,
    /** SRTO_OHEADBW: retransmission headroom over the input rate, 5..100 %. */
    val overheadPct: Int = DEFAULT_OVERHEAD_PCT,
    /** SRTO_PAYLOADSIZE in bytes. Must be a multiple of 188 (MPEG-TS): 1316, 1128, 940... */
    val payloadSize: Int = DEFAULT_PAYLOAD_SIZE,
    /** Absolute SRTO_MAXBW in kbps. 0 = relative: max(estimated input, encoder bitrate) x (1 + overhead). */
    val maxBwKbps: Int = 0,
    /** Lower the encoder bitrate while the sender queue builds up (see [BitrateAdapter]). */
    val adaptive: Boolean = false,
    /** Floor for the adaptive bitrate, in kbps. The ceiling is the configured bitrate. */
    val adaptMinKbps: Int = DEFAULT_ADAPT_MIN_KBPS
) {
    companion object {
        const val DEFAULT_LATENCY_MS = 500
        const val DEFAULT_IFRAME_SEC = 1
        const val DEFAULT_OVERHEAD_PCT = 25
        const val DEFAULT_PAYLOAD_SIZE = 1316
        const val DEFAULT_ADAPT_MIN_KBPS = 1200
    }
}

/**
 * Delay-based bitrate control for a link whose capacity drops for a few seconds at a time
 * (Starlink episodes): when the link drains slower than the encoder fills it, the age of the
 * oldest unacknowledged packet (libsrt msSndBuf) grows above the path RTT. Past the SRT latency
 * those packets expire and the picture freezes. Cutting the encoder bitrate below the reduced
 * capacity lets the queue drain; the picture gets softer instead of freezing.
 *
 *  queue = msSndBuf - (minimum RTT over the last [BASE_RTT_WINDOW_MS])
 *  - queue > [HIGH_QUEUE_MS] for [HIGH_SAMPLES] consecutive samples: target *= [DECREASE_FACTOR],
 *    at most every [DECREASE_COOLDOWN_MS], never below the floor;
 *  - queue < [LOW_QUEUE_MS] for [RECOVER_AFTER_LOW_MS], and [HOLD_AFTER_DECREASE_MS] after the
 *    last decrease: target += [INCREASE_STEP] x ceiling, at most every [INCREASE_PERIOD_MS].
 *
 * Thresholds come from tests 06-09: in normal operation msSndBuf has p50 46 ms / p90 74 ms over
 * an RTT of ~45 ms; 85 % of the frozen time happened with msSndBuf above 60 % of the latency.
 * Replaying those recordings through this logic (1 Hz), it was already reduced within 2 s of the
 * first freeze in 92 % of the episodes, at a cost of ~6 % of the average bitrate in clean runs.
 * [update] runs only on the adapter thread; the public fields are read by the 1 Hz stats tick.
 */
class BitrateAdapter(private val floorBps: Int, private val ceilingBps: Int) {
    @Volatile var targetBps = ceilingBps
        private set
    @Volatile var baseRttMs = 0.0
        private set
    @Volatile var queueMs = 0.0
        private set
    @Volatile var decreases = 0L
        private set
    @Volatile var increases = 0L
        private set
    @Volatile var state = "steady"
        private set

    private val rttWindow = ArrayDeque<Pair<Long, Double>>()
    private var lastDecreaseMs = Long.MIN_VALUE / 2
    private var lastIncreaseMs = Long.MIN_VALUE / 2
    private var lowSinceMs = -1L
    private var highCount = 0

    /** Feeds one sample; returns the new target bitrate if it changed, else null. */
    fun update(nowMs: Long, rttMs: Double, sndBufMs: Double): Int? {
        if (rttMs > 0) {
            rttWindow.addLast(nowMs to rttMs)
            while (rttWindow.isNotEmpty() && nowMs - rttWindow.first().first > BASE_RTT_WINDOW_MS) {
                rttWindow.removeFirst()
            }
        }
        if (rttWindow.isEmpty()) return null
        baseRttMs = rttWindow.minOf { it.second }
        queueMs = (sndBufMs - baseRttMs).coerceAtLeast(0.0)

        if (queueMs > HIGH_QUEUE_MS) {
            lowSinceMs = -1L
            highCount++
            state = "congested"
            if (highCount >= HIGH_SAMPLES &&
                nowMs - lastDecreaseMs >= DECREASE_COOLDOWN_MS && targetBps > floorBps) {
                lastDecreaseMs = nowMs
                decreases++
                return setTarget((targetBps * DECREASE_FACTOR).toInt())
            }
            return null
        }
        highCount = 0
        if (queueMs < LOW_QUEUE_MS) {
            if (lowSinceMs < 0) lowSinceMs = nowMs
        } else {
            lowSinceMs = -1L
        }
        val canIncrease = targetBps < ceilingBps &&
                lowSinceMs >= 0 && nowMs - lowSinceMs >= RECOVER_AFTER_LOW_MS &&
                nowMs - lastDecreaseMs >= HOLD_AFTER_DECREASE_MS &&
                nowMs - lastIncreaseMs >= INCREASE_PERIOD_MS
        state = when {
            canIncrease -> "recovering"
            targetBps < ceilingBps -> "holding"
            else -> "steady"
        }
        if (canIncrease) {
            lastIncreaseMs = nowMs
            increases++
            return setTarget(targetBps + (ceilingBps * INCREASE_STEP).toInt())
        }
        return null
    }

    private fun setTarget(bps: Int): Int? {
        // Round to 50 kbps so logs and CSVs stay readable.
        val rounded = (bps.coerceIn(floorBps, ceilingBps) / 50_000) * 50_000
        val next = rounded.coerceIn(floorBps, ceilingBps)
        if (next == targetBps) return null
        targetBps = next
        return next
    }

    companion object {
        const val SAMPLE_PERIOD_MS = 200L
        const val BASE_RTT_WINDOW_MS = 30_000L
        const val HIGH_QUEUE_MS = 100.0
        const val HIGH_SAMPLES = 2
        const val LOW_QUEUE_MS = 30.0
        const val DECREASE_FACTOR = 0.6
        const val DECREASE_COOLDOWN_MS = 600L
        const val RECOVER_AFTER_LOW_MS = 2_000L
        const val HOLD_AFTER_DECREASE_MS = 3_000L
        const val INCREASE_PERIOD_MS = 1_000L
        const val INCREASE_STEP = 0.15
        /** No decisions right after connecting: the first queue samples include the handshake burst. */
        const val WARMUP_MS = 3_000L
    }
}

/**
 * H.264 over MPEG-TS over SRT (caller mode), using:
 *  - RootEncoder [VideoEncoder] (MediaCodec, Surface input) for encoding;
 *  - RootEncoder's MPEG-TS packetizer for muxing (the format MediaMTX already accepts);
 *  - libsrt 1.5 (via srtdroid) for transport: real SRT live-mode pacing, retransmission,
 *    too-late drop and statistics (srt_bstats), instead of RootEncoder's Kotlin SRT client.
 */
class SrtStreamer(@Suppress("unused") private val context: Context) {

    private val TAG = "SrtStreamer"
    private val main = Handler(Looper.getMainLooper())

    var onSurfaceReady: ((Surface, Int, Int) -> Unit)? = null
    var onSurfaceDestroyed: ((Surface) -> Unit)? = null

    private var config: VideoStreamConfig = VideoStreamConfig.hd()
    private var params = SrtParams()
    private var url: String? = null
    private var wanted = false

    @Volatile private var session: Session? = null
    @Volatile private var lastEffective: JSONObject = JSONObject().put("state", "idle")
    @Volatile private var lastSample: JSONObject = JSONObject()
    private val history = ArrayDeque<JSONObject>()

    /** elapsedRealtime of the last successful connection (0 = never). */
    @Volatile var connectedAtMs: Long = 0L
        private set

    val isStreaming: Boolean get() = session != null

    // ------------------------------------------------------------------------------------
    // Session: one encoder + one SRT socket. Recreated on any parameter change.
    // ------------------------------------------------------------------------------------

    private inner class Session(
        val width: Int,
        val height: Int,
        val fps: Int,
        val bitrateBps: Int,
        val p: SrtParams
    ) : GetVideoData {
        val encoder = VideoEncoder(this)
        @Volatile var socket: SrtSocket? = null
        @Volatile var surface: Surface? = null
        @Volatile var connected = false
        @Volatile var alive = true
        @Volatile var waitKeyframe = true
        var connectStarted = false
        var negotiatedLatencyMs: Int? = null

        @Volatile var sps: ByteBuffer? = null
        @Volatile var pps: ByteBuffer? = null

        // encoder -> sender queue (~1 s of video). Full = network can't keep up.
        val queue = ArrayBlockingQueue<MediaFrame>(fps.coerceAtLeast(10))
        var senderThread: Thread? = null

        // Bitrate currently asked of the encoder. Starts at [bitrateBps] (the ceiling) and only
        // moves through [setEncoderBitrate] (adaptive control or POST /video/srt/bitrate).
        @Volatile var targetBps = bitrateBps
        val bitrateChanges = AtomicLong()
        @Volatile var adapter: BitrateAdapter? = null
        var adapterThread: Thread? = null

        /** Any thread. Changes the encoder bitrate on the fly (no restart, no new keyframe). */
        fun setEncoderBitrate(bps: Int, reason: String) {
            if (!alive || bps == targetBps) return
            val old = targetBps
            targetBps = bps
            bitrateChanges.incrementAndGet()
            runCatching { encoder.setVideoBitrateOnFly(bps) }
                .onFailure { Log.e(TAG, "setVideoBitrateOnFly($bps) failed: ${it.message}") }
            Log.i(TAG, "BITRATE ${old / 1000} -> ${bps / 1000} kbps ($reason)")
        }

        /** Runs on [adapterThread]: samples the sender queue at 5 Hz and drives [adapter]. */
        fun adapterLoop(sock: SrtSocket, a: BitrateAdapter) {
            val start = SystemClock.elapsedRealtime()
            while (alive && connected) {
                try {
                    Thread.sleep(BitrateAdapter.SAMPLE_PERIOD_MS)
                } catch (_: InterruptedException) {
                    return
                }
                val st = runCatching { sock.bstats(false) }.getOrNull() ?: continue
                val now = SystemClock.elapsedRealtime()
                if (now - start < BitrateAdapter.WARMUP_MS) continue
                val next = a.update(now, st.msRTT, st.msSndBuf.toDouble())
                if (next != null) {
                    setEncoderBitrate(next, "adaptive ${a.state} queue=${"%.0f".format(a.queueMs)}ms " +
                            "baseRtt=${"%.0f".format(a.baseRttMs)}ms")
                }
            }
        }

        // Encoder counters (codec thread writes, stats tick reads)
        val encFrames = AtomicLong()
        val encBytes = AtomicLong()
        val encKeyFrames = AtomicLong()
        val encMaxFrameBytes = AtomicLong()
        val encLastKeyBytes = AtomicLong()
        val queueDrops = AtomicLong()
        val sentFrames = AtomicLong()
        val sendErrors = AtomicLong()
        // previous totals for deltas
        var prevEncFrames = 0L
        var prevEncBytes = 0L
        var prevEncKeys = 0L
        var prevQueueDrops = 0L
        var prevSentFrames = 0L

        fun current() = session === this

        override fun onVideoFormat(mediaFormat: MediaFormat) {
            Log.i(TAG, "Encoder output format: $mediaFormat")
        }

        override fun onVideoInfo(sps: ByteBuffer, pps: ByteBuffer?, vps: ByteBuffer?) {
            if (!current()) return
            this.sps = sps.duplicate()
            this.pps = pps?.duplicate()
            main.post { if (current()) connectIfNeeded(this) }
        }

        override fun getVideoData(h264Buffer: ByteBuffer, info: MediaCodec.BufferInfo) {
            if (!alive) return
            if (info.flags and MediaCodec.BUFFER_FLAG_CODEC_CONFIG != 0) return
            val isKey = info.flags and MediaCodec.BUFFER_FLAG_KEY_FRAME != 0
            val size = info.size

            encFrames.incrementAndGet()
            encBytes.addAndGet(size.toLong())
            if (size > encMaxFrameBytes.get()) encMaxFrameBytes.set(size.toLong())
            if (isKey) { encKeyFrames.incrementAndGet(); encLastKeyBytes.set(size.toLong()) }

            if (!connected) return
            if (waitKeyframe) {
                if (!isKey) return
                waitKeyframe = false
            }

            val copy = ByteBuffer.allocate(size)
            val src = h264Buffer.duplicate()
            src.position(info.offset)
            src.limit(info.offset + size)
            copy.put(src)
            copy.flip()
            val frame = MediaFrame(
                copy,
                MediaFrame.Info(0, size, info.presentationTimeUs, isKey, info.flags),
                MediaFrame.Type.VIDEO
            )
            if (!queue.offer(frame)) {
                // Sender is behind by ~1 s: drop everything and restart from a keyframe.
                val dropped = queue.size + 1
                queue.clear()
                queueDrops.addAndGet(dropped.toLong())
                waitKeyframe = true
                runCatching { encoder.requestKeyframe() }
                Log.w(TAG, "encoder->SRT queue full: dropped $dropped frames, waiting for keyframe")
            }
        }

        /** Runs on [senderThread]: MPEG-TS mux + srt_send. */
        fun senderLoop(sock: SrtSocket) {
            val service = Mpeg2TsService().apply {
                addTrack(VideoCodec.H264.toCodec())
                generatePmt()
            }
            val psiManager = PsiManager(service).apply {
                upgradePatVersion()
                upgradeSdtVersion()
            }
            val chunkSize = p.payloadSize / MpegTsPacketizer.packetSize
            val psiPacketizer = MpegTsPacketizer(psiManager)
            val videoPacket = H264Packet(p.payloadSize, psiManager)
            val s = sps; val pp = pps
            if (s == null || pp == null) {
                main.post { if (current()) onLost("no SPS/PPS") }
                return
            }
            videoPacket.sendVideoInfo(s, pp)

            try {
                runBlocking {
                    val psi = listOfNotNull(psiManager.getPat(), psiManager.getPmt(), psiManager.getSdt())
                    psiPacketizer.write(psi).chunkPackets(chunkSize).forEach { sock.send(it) }

                    while (alive) {
                        val frame = queue.poll(200, TimeUnit.MILLISECONDS) ?: continue
                        videoPacket.createAndSendPacket(frame) { packets ->
                            val isKey = packets[0].isKey
                            psiManager.checkSendInfo(isKey, psiPacketizer, chunkSize)
                                .forEach { sock.send(it.buffer) }
                            packets.forEach { sock.send(it.buffer) }
                        }
                        sentFrames.incrementAndGet()
                    }
                }
            } catch (e: Exception) {
                if (alive) {
                    sendErrors.incrementAndGet()
                    Log.e(TAG, "SRT send error: ${e.message}")
                    main.post { if (current()) onLost("send: ${e.message}") }
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------
    // 1 Hz stats
    // ------------------------------------------------------------------------------------

    private val statsTick = object : Runnable {
        override fun run() {
            val s = session
            if (s != null && s.connected) sampleStats(s)
            main.postDelayed(this, 1000)
        }
    }

    init {
        runCatching { Srt.startUp() }
        main.postDelayed(statsTick, 1000)
    }

    // ------------------------------------------------------------------------------------
    // Public API (any thread)
    // ------------------------------------------------------------------------------------

    fun prepareVideo(cfg: VideoStreamConfig): Boolean {
        main.post { config = cfg }
        return true
    }

    fun startStream(srtUrl: String) {
        main.post {
            val changed = srtUrl != url
            url = srtUrl
            wanted = true
            if (session == null || changed) openSession()
        }
    }

    fun stopStream() {
        main.post {
            wanted = false
            main.removeCallbacks(retry)
            closeSession()
            Log.i(TAG, "Stopped SRT stream")
        }
    }

    fun applyParams(p: SrtParams) {
        main.post {
            params = p
            Log.i(TAG, "PARAMS requested $p")
            if (wanted) openSession()
        }
    }

    fun release() {
        main.removeCallbacksAndMessages(null)
        main.post { wanted = false; closeSession() }
    }

    /** Configuration actually in use (read back from libsrt after the handshake). */
    fun effectiveConfig(): JSONObject = JSONObject(lastEffective.toString())

    /** Last 1 Hz sample (sender libsrt stats + encoder stats). */
    fun latestStats(): JSONObject = JSONObject(lastSample.toString())

    fun statsHistory(n: Int): JSONArray = synchronized(history) {
        JSONArray().apply { history.toList().takeLast(n.coerceAtLeast(1)).forEach { put(it) } }
    }

    // ------------------------------------------------------------------------------------
    // Control (main thread only)
    // ------------------------------------------------------------------------------------

    private val retry = Runnable { if (wanted && session == null) openSession() }

    private fun openSession() {
        closeSession()
        val w = if (config.usesSourceResolution) StreamOptions.FULL_HD_WIDTH else config.width
        val h = if (config.usesSourceResolution) StreamOptions.FULL_HD_HEIGHT else config.height
        val fps = params.fps ?: config.fps
        val bps = params.kbps?.times(1000) ?: config.copy(width = w, height = h).senderBitrateBps()
        val s = Session(w, h, fps, bps, params)
        session = s
        lastEffective = JSONObject().put("state", "connecting").put("requested", requestedJson(s))
        startEncoder(s)
    }

    private fun startEncoder(s: Session) {
        Log.i(TAG, "ENCODER w=${s.width} h=${s.height} fps=${s.fps} kbps=${s.bitrateBps / 1000} iframe=${s.p.iframeSec}s")
        try {
            val ok = s.encoder.prepareVideoEncoder(
                s.width, s.height, s.fps, s.bitrateBps, 0, s.p.iframeSec, FormatVideoEncoder.SURFACE
            )
            if (!ok) { onLost("encoder prepare failed"); return }
            val inputSurface = s.encoder.inputSurface ?: run { onLost("inputSurface is null"); return }
            s.surface = inputSurface
            s.encoder.start()
            onSurfaceReady?.invoke(inputSurface, s.width, s.height)
        } catch (e: Exception) {
            onLost("encoder: ${e.message}")
        }
    }

    private fun connectIfNeeded(s: Session) {
        if (s.connectStarted) return
        val u = url ?: return
        s.connectStarted = true

        val uri = runCatching { URI(u) }.getOrNull()
        val host = uri?.host
        val port = uri?.port?.takeIf { it > 0 } ?: 8890
        val streamId = uri?.rawPath?.removePrefix("/")?.takeIf { it.isNotEmpty() }
        if (host == null || streamId == null) { onLost("malformed url $u"); return }

        val p = s.p
        val payload = (p.payloadSize / 188).coerceIn(1, 7) * 188
        val overhead = p.overheadPct.coerceIn(5, 100)
        val minInputBytes = s.bitrateBps / 8L
        val maxBwBytes = if (p.maxBwKbps > 0) p.maxBwKbps * 1000L / 8 else 0L

        Log.i(TAG, "CONNECT srt://$host:$port streamid=$streamId latency=${p.latencyMs}ms payload=$payload " +
                "oheadbw=$overhead% mininputbw=${minInputBytes * 8 / 1000}kbps maxbw=${if (p.maxBwKbps > 0) "${p.maxBwKbps}kbps" else "relative"}")

        Thread({
            val sock = SrtSocket()
            try {
                // TRANSTYPE must come first: it resets the other options to live defaults.
                sock.setSockFlag(SockOpt.TRANSTYPE, Transtype.LIVE)
                // MSS = full IP packet (payload + 16 SRT + 8 UDP + 20 IP). libsrt pads handshake
                // packets to MSS; 1500 B packets may not fit the IPsec tunnel (DF) and the
                // handshake times out. Keep every packet the size of a data packet.
                sock.setSockFlag(SockOpt.MSS, payload + 44)
                sock.setSockFlag(SockOpt.PAYLOADSIZE, payload)
                sock.setSockFlag(SockOpt.LATENCY, p.latencyMs)
                sock.setSockFlag(SockOpt.TLPKTDROP, true)
                sock.setSockFlag(SockOpt.STREAMID, streamId)
                sock.setSockFlag(SockOpt.CONNTIMEO, 4000)
                sock.setSockFlag(SockOpt.PEERIDLETIMEO, 5000)
                // Pacing: MAXBW=0 -> max(INPUTBW estimate, MININPUTBW) * (1 + OHEADBW)
                sock.setSockFlag(SockOpt.INPUTBW, 0L)
                sock.setSockFlag(SockOpt.MININPUTBW, minInputBytes)
                sock.setSockFlag(SockOpt.OHEADBW, overhead)
                sock.setSockFlag(SockOpt.MAXBW, maxBwBytes)

                sock.connect(host, port)
            } catch (e: Exception) {
                runCatching { sock.close() }
                main.post { if (session === s) onLost("connect failed: ${e.message}") }
                return@Thread
            }
            main.post {
                if (session !== s || !s.alive) { Thread { runCatching { sock.close() } }.start(); return@post }
                s.socket = sock
                onConnected(s, sock, host, port, streamId)
            }
        }, "srt-connect").start()
    }

    private fun onConnected(s: Session, sock: SrtSocket, host: String, port: Int, streamId: String) {
        val st = runCatching { sock.bstats(false) }.getOrNull()
        s.negotiatedLatencyMs = st?.msSndTsbPdDelay
        val eff = effectiveJson(s, sock, host, port, streamId)
        lastEffective = eff
        Log.i(TAG, "CONNECTED effective=$eff")
        if (s.negotiatedLatencyMs != null && s.negotiatedLatencyMs != s.p.latencyMs) {
            Log.w(TAG, "Negotiated latency ${s.negotiatedLatencyMs} ms differs from requested ${s.p.latencyMs} ms " +
                    "(SRT uses the max of both peers)")
        }
        s.waitKeyframe = true
        s.connected = true
        s.senderThread = Thread({ s.senderLoop(sock) }, "srt-sender").apply {
            priority = Thread.MAX_PRIORITY
            start()
        }
        runCatching { s.encoder.requestKeyframe() }
        if (s.p.adaptive) {
            val floor = (s.p.adaptMinKbps * 1000).coerceAtMost(s.bitrateBps)
            val a = BitrateAdapter(floor, s.bitrateBps)
            s.adapter = a
            s.adapterThread = Thread({ s.adapterLoop(sock, a) }, "srt-bitrate-adapter").apply { start() }
            Log.i(TAG, "ADAPTIVE bitrate on: ${floor / 1000}..${s.bitrateBps / 1000} kbps")
        }
        connectedAtMs = SystemClock.elapsedRealtime()
    }

    /**
     * Test hook (POST /video/srt/bitrate): sets the encoder bitrate now, without restarting the
     * stream, to measure how fast the encoder follows. Refused while adaptive control is on (the
     * controller would override it) and above the configured bitrate (the SRT pacing, MININPUTBW,
     * was sized for it). Returns null on success, else the reason.
     */
    fun setBitrateNow(kbps: Int): String? {
        val s = session ?: return "no stream"
        if (!s.connected) return "not connected"
        if (s.adapter != null) return "adaptive bitrate is on"
        if (kbps < 300 || kbps * 1000 > s.bitrateBps) return "kbps must be 300..${s.bitrateBps / 1000}"
        s.setEncoderBitrate(kbps * 1000, "manual (HTTP)")
        return null
    }

    private fun closeSession() {
        val s = session ?: return
        session = null
        s.alive = false
        s.connected = false
        s.queue.clear()
        s.surface?.let { surf ->
            s.surface = null
            runCatching { onSurfaceDestroyed?.invoke(surf) }
        }
        runCatching { s.encoder.stop() }
        val sock = s.socket
        s.socket = null
        val sender = s.senderThread
        s.adapterThread?.interrupt()
        Thread({
            runCatching { sender?.join(500) }
            runCatching { sock?.close() }
        }, "srt-close").start()
        lastEffective = JSONObject().put("state", "idle")
    }

    private fun onLost(reason: String) {
        Log.e(TAG, "SRT session lost: $reason")
        closeSession()
        lastEffective = JSONObject().put("state", "error").put("reason", reason)
        if (wanted) {
            main.removeCallbacks(retry)
            main.postDelayed(retry, 1500)
        }
    }

    // ------------------------------------------------------------------------------------
    // Stats / JSON
    // ------------------------------------------------------------------------------------

    private fun sampleStats(s: Session) {
        val sock = s.socket ?: return
        if (runCatching { sock.sockState }.getOrNull() == SockStatus.BROKEN) {
            onLost("socket broken")
            return
        }
        val st: Stats = runCatching { sock.bstats(true) }.getOrNull() ?: return

        val frames = s.encFrames.get(); val bytes = s.encBytes.get(); val keys = s.encKeyFrames.get()
        val drops = s.queueDrops.get(); val sent = s.sentFrames.get()
        val dFrames = frames - s.prevEncFrames
        val dBytes = bytes - s.prevEncBytes
        val dKeys = keys - s.prevEncKeys
        val dDrops = drops - s.prevQueueDrops
        val dSent = sent - s.prevSentFrames
        s.prevEncFrames = frames; s.prevEncBytes = bytes; s.prevEncKeys = keys
        s.prevQueueDrops = drops; s.prevSentFrames = sent
        val maxFrame = s.encMaxFrameBytes.getAndSet(0)

        val sample = JSONObject()
            .put("ts", System.currentTimeMillis())
            .put("encoder", JSONObject()
                .put("fps", dFrames)
                .put("kbps", dBytes * 8 / 1000)
                .put("keyframes", dKeys)
                .put("maxFrameBytes", maxFrame)
                .put("lastKeyframeBytes", s.encLastKeyBytes.get())
                .put("avgFrameBytes", if (dFrames > 0) dBytes / dFrames else 0)
                .put("queue", s.queue.size)
                .put("queueDrops", dDrops)
                .put("framesSent", dSent)
                .put("configuredKbps", s.bitrateBps / 1000)
                .put("targetKbps", s.targetBps / 1000)
                .put("bitrateChanges", s.bitrateChanges.get()))
            .put("adapt", adaptJson(s))
            .put("srt", JSONObject()
                .put("mbpsSendRate", st.mbpsSendRate)
                .put("msRTT", st.msRTT)
                .put("mbpsBandwidth", st.mbpsBandwidth)
                .put("mbpsMaxBW", st.mbpsMaxBW)
                .put("usPktSndPeriod", st.usPktSndPeriod)
                .put("pktSent", st.pktSent)
                .put("pktRetrans", st.pktRetrans)
                .put("pktSndLoss", st.pktSndLoss)
                .put("pktSndDrop", st.pktSndDrop)
                .put("pktRecvNAK", st.pktRecvNAK)
                .put("pktFlightSize", st.pktFlightSize)
                .put("pktSndBuf", st.pktSndBuf)
                .put("msSndBuf", st.msSndBuf)
                .put("byteAvailSndBuf", st.byteAvailSndBuf)
                .put("msSndTsbPdDelay", st.msSndTsbPdDelay)
                .put("pktSentTotal", st.pktSentTotal)
                .put("pktRetransTotal", st.pktRetransTotal)
                .put("pktSndLossTotal", st.pktSndLossTotal)
                .put("pktSndDropTotal", st.pktSndDropTotal))
        lastSample = sample
        synchronized(history) {
            history.addLast(sample)
            while (history.size > 600) history.removeFirst()
        }

        Log.i(TAG, "STATS enc_fps=$dFrames enc_kbps=${dBytes * 8 / 1000} target=${s.targetBps / 1000} maxFrame=$maxFrame q=${s.queue.size} qDrop=$dDrops | " +
                "srt rate=${"%.2f".format(st.mbpsSendRate)}Mbps rtt=${"%.0f".format(st.msRTT)}ms bw=${"%.1f".format(st.mbpsBandwidth)} " +
                "maxbw=${"%.2f".format(st.mbpsMaxBW)} sent=${st.pktSent} retrans=${st.pktRetrans} loss=${st.pktSndLoss} " +
                "drop=${st.pktSndDrop} flight=${st.pktFlightSize} sndbuf=${st.msSndBuf}ms lat=${st.msSndTsbPdDelay}ms")
    }

    private fun requestedJson(s: Session) = JSONObject()
        .put("width", s.width).put("height", s.height).put("fps", s.fps)
        .put("kbps", s.bitrateBps / 1000).put("iframeSec", s.p.iframeSec)
        .put("latencyMs", s.p.latencyMs).put("overheadPct", s.p.overheadPct)
        .put("payloadSize", s.p.payloadSize).put("maxBwKbps", s.p.maxBwKbps)
        .put("adaptive", if (s.p.adaptive) 1 else 0).put("adaptMinKbps", s.p.adaptMinKbps)

    private fun adaptJson(s: Session): JSONObject {
        val a = s.adapter ?: return JSONObject().put("enabled", 0)
        return JSONObject()
            .put("enabled", 1)
            .put("state", a.state)
            .put("queueMs", Math.round(a.queueMs))
            .put("baseRttMs", Math.round(a.baseRttMs))
            .put("decreases", a.decreases)
            .put("increases", a.increases)
    }

    private fun effectiveJson(s: Session, sock: SrtSocket, host: String, port: Int, streamId: String): JSONObject {
        fun flag(o: SockOpt): Any? = runCatching { sock.getSockFlag(o) }.getOrNull()
        val lat = s.negotiatedLatencyMs ?: (flag(SockOpt.PEERLATENCY) as? Int)
        val payload = flag(SockOpt.PAYLOADSIZE) ?: s.p.payloadSize
        val oh = flag(SockOpt.OHEADBW) ?: s.p.overheadPct
        val adapt = if (s.p.adaptive) "_adapt${s.p.adaptMinKbps}" else ""
        val runName = "${s.height}p${s.fps}_${s.bitrateBps / 1000}k_gop${s.p.iframeSec}s_lat${lat}ms_oh${oh}_pl$payload$adapt"
        val v = runCatching { Srt.version }.getOrDefault(0)
        return JSONObject()
            .put("state", "connected")
            .put("runName", runName)
            .put("url", "srt://$host:$port")
            .put("streamId", streamId)
            .put("libsrt", "${v shr 16 and 0xFF}.${v shr 8 and 0xFF}.${v and 0xFF}")
            .put("requested", requestedJson(s))
            .put("encoder", JSONObject()
                .put("width", s.width).put("height", s.height).put("fps", s.fps)
                .put("kbps", s.bitrateBps / 1000).put("iframeSec", s.p.iframeSec)
                .put("rateControl", "CBR if supported by the codec (RootEncoder), see logcat 'VideoEncoder'")
                .put("adaptive", if (s.p.adaptive) 1 else 0)
                .put("adaptMinKbps", if (s.p.adaptive) (s.p.adaptMinKbps * 1000).coerceAtMost(s.bitrateBps) / 1000 else JSONObject.NULL))
            .put("srt", JSONObject()
                .put("latencyRequestedMs", s.p.latencyMs)
                .put("latencyNegotiatedMs", lat ?: JSONObject.NULL)
                .put("peerLatencyMs", flag(SockOpt.PEERLATENCY) ?: JSONObject.NULL)
                .put("rcvLatencyMs", flag(SockOpt.RCVLATENCY) ?: JSONObject.NULL)
                .put("payloadSize", payload)
                .put("overheadPct", oh)
                .put("maxBwBytesPerSec", flag(SockOpt.MAXBW) ?: JSONObject.NULL)
                .put("inputBwBytesPerSec", flag(SockOpt.INPUTBW) ?: JSONObject.NULL)
                .put("minInputBwBytesPerSec", flag(SockOpt.MININPUTBW) ?: JSONObject.NULL)
                .put("tlPktDrop", flag(SockOpt.TLPKTDROP) ?: JSONObject.NULL)
                .put("mss", flag(SockOpt.MSS) ?: JSONObject.NULL))
    }
}
