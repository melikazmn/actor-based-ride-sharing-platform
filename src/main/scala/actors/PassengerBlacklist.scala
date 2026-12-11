package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors

object PassengerBlacklist:

  final case class EligibilityResult(rideId: Int, passengerId: Int, eligible: Boolean)

  sealed trait Command
  final case class CheckEligibility(rideId: Int,passengerId: Int,
  replyTo: ActorRef[EligibilityResult]) extends Command

  def apply(blacklistedPassengers: Set[Int]): Behavior[Command] =
    Behaviors.receiveMessage {
      case CheckEligibility(rideId, passengerId, replyTo) =>
        val eligible = !blacklistedPassengers.contains(passengerId)
        replyTo ! EligibilityResult(rideId, passengerId, eligible)
        Behaviors.same
    }
