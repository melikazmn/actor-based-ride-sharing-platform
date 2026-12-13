package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import models.Location

object PricingService:
  final case class FareCalculated(rideId: Int, amount: Double)

  sealed trait Command
  final case class CalculateFare(
    rideId: Int,
    pickup: Location,
    dropoff: Location,
    replyTo: ActorRef[FareCalculated]
  ) extends Command

  def apply(): Behavior[Command] =
    Behaviors.receiveMessage {
      case CalculateFare(rideId, pickup, dropoff, replyTo) =>
        // Fare formula: $3 base fare plus $1.50 per Euclidean distance unit.
        val distance = pickup.distance(dropoff)
        val baseFare = 3.0
        val pricePerDistanceUnit = 1.5
        val fare = baseFare + distance * pricePerDistanceUnit

        replyTo ! FareCalculated(rideId, fare)
        Behaviors.same
    }
