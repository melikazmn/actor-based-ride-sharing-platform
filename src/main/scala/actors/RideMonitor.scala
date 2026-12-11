package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors

object RideMonitor:

  sealed trait Command

  final case class RecordCompletedRide(
      rideId: Int,
      fare: Double,
      paymentSucceeded: Boolean
  ) extends Command

  final case class GetAnalytics(
      replyTo: ActorRef[Analytics]
  ) extends Command

  final case class Analytics(
      completedRideCount: Int,
      successfulPaymentRevenue: Double
  )

  private final case class RideRecord(
      fare: Double,
      paymentSucceeded: Boolean
  )

  def apply(): Behavior[Command] =
    monitor(Map.empty)

  private def monitor(
      completedRides: Map[Int, RideRecord]
  ): Behavior[Command] =
    Behaviors.receiveMessage {
      case RecordCompletedRide(rideId, fare, paymentSucceeded) =>
        if completedRides.contains(rideId) then
          println(s"Ride $rideId is already recorded.")
          Behaviors.same
        else
          val updatedRides = completedRides.updated(
            rideId,
            RideRecord(fare, paymentSucceeded)
          )
          println(s"RideMonitor recorded completed ride $rideId.")
          monitor(updatedRides)

      case GetAnalytics(replyTo) =>
        val revenue = completedRides.values
          .filter(_.paymentSucceeded)
          .map(_.fare)
          .sum

        replyTo ! Analytics(
          completedRideCount = completedRides.size,
          successfulPaymentRevenue = revenue
        )
        Behaviors.same
    }
