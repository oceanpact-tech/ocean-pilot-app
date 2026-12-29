package dji.sampleV5.aircraft.controller

import dji.sdk.keyvalue.value.flightcontroller.FlightMode
import kotlin.math.abs

/** Native DJI maneuvers whose end is detected from flight controller telemetry. */
enum class Maneuver { TAKEOFF, TAKEOFF_TO_HEIGHT, LANDING, RETURN_TO_HOME }

/** One reading of the flight controller state. */
data class FlightSnapshot(
    val motorsOn: Boolean,
    val flying: Boolean,
    val mode: FlightMode,
    val verticalSpeed: Double   // m/s; only the magnitude is used
)

/**
 * Decides when a native maneuver is over by looking at what the aircraft is doing.
 *
 * Feed it periodically through [update]; pass null while the flight controller is disconnected or
 * its state is unknown, so that missing telemetry is never mistaken for "landed".
 *
 * An end condition must hold for [SETTLE_MS] before it counts, because the DJI keys are pushed
 * independently (e.g. isFlying may turn true before the flight mode reads AUTO_TAKE_OFF).
 *
 * The only time limit is [START_TIMEOUT_MS]: it covers a command the SDK accepted but the aircraft
 * never started, and never ends a maneuver that is in progress.
 */
class ManeuverMonitor(private val maneuver: Maneuver, startMs: Long) {

    enum class Result { RUNNING, COMPLETED, INTERRUPTED, NOT_STARTED }

    private var startWindowMs = startMs
    private var started = false
    private var maneuverModeSeen = false
    private var candidate = Result.RUNNING
    private var candidateSinceMs = startMs

    /** The SDK accepted the command: count the start window from here. */
    fun onAccepted(nowMs: Long) {
        startWindowMs = nowMs
    }

    fun update(snapshot: FlightSnapshot?, nowMs: Long): Result {
        if (snapshot == null) {
            candidate = Result.RUNNING
            if (!started) startWindowMs = nowMs
            return Result.RUNNING
        }

        if (snapshot.mode in maneuverModes()) maneuverModeSeen = true
        if (hasStarted(snapshot)) started = true

        if (!started && nowMs - startWindowMs >= START_TIMEOUT_MS && !isLanded(snapshot, maneuver))
            return Result.NOT_STARTED

        val current = evaluate(snapshot)
        if (current != candidate) {
            candidate = current
            candidateSinceMs = nowMs
        }
        return if (current != Result.RUNNING && nowMs - candidateSinceMs >= SETTLE_MS) current
               else Result.RUNNING
    }

    private fun isTakeoff() = maneuver == Maneuver.TAKEOFF || maneuver == Maneuver.TAKEOFF_TO_HEIGHT

    private fun isLanded(s: FlightSnapshot, m: Maneuver) =
        (m == Maneuver.LANDING || m == Maneuver.RETURN_TO_HOME) && !s.motorsOn && !s.flying

    private fun maneuverModes(): Set<FlightMode> = when (maneuver) {
        Maneuver.TAKEOFF -> TAKEOFF_MODES
        Maneuver.TAKEOFF_TO_HEIGHT -> TAKEOFF_MODES + FlightMode.WAYPOINT
        Maneuver.LANDING -> LANDING_MODES
        Maneuver.RETURN_TO_HOME -> LANDING_MODES + FlightMode.GO_HOME
    }

    private fun hasStarted(s: FlightSnapshot): Boolean =
        if (isTakeoff()) s.motorsOn || s.flying
        else maneuverModeSeen || abs(s.verticalSpeed) >= MOVING_M_S

    private fun evaluate(s: FlightSnapshot): Result {
        val leftManeuverMode = s.mode !in maneuverModes() && s.mode !in NEUTRAL_MODES

        if (isTakeoff()) return when {
            // Motors ran and stopped without leaving the ground.
            started && !s.motorsOn && !s.flying -> Result.INTERRUPTED
            // If the takeoff mode was never observed, require a stable altitude as well.
            s.flying && leftManeuverMode && (maneuverModeSeen || abs(s.verticalSpeed) < MOVING_M_S) ->
                Result.COMPLETED
            else -> Result.RUNNING
        }

        return when {
            !s.motorsOn && !s.flying -> Result.COMPLETED
            // Still airborne but no longer landing/returning: cancelled, or RTH ended in a hover.
            s.flying && maneuverModeSeen && leftManeuverMode -> Result.INTERRUPTED
            else -> Result.RUNNING
        }
    }

    companion object {
        const val SETTLE_MS = 1_000L
        const val START_TIMEOUT_MS = 15_000L
        private const val MOVING_M_S = 0.3

        private val TAKEOFF_MODES =
            setOf(FlightMode.MOTOR_START, FlightMode.TAKE_OFF_READY, FlightMode.AUTO_TAKE_OFF)
        private val LANDING_MODES =
            setOf(FlightMode.AUTO_LANDING, FlightMode.FORCE_LANDING, FlightMode.ATTI_LANDING)
        // Can show up in the middle of a maneuver: they never count as leaving it.
        private val NEUTRAL_MODES =
            setOf(FlightMode.UNKNOWN, FlightMode.AUTO_AVOIDANCE, FlightMode.APAS)
    }
}
