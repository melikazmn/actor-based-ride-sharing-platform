package actors

import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.ActorRef
import models.Location

object Passenger:

  sealed trait Command

  enum RideRejectionReason:
    case NoDriverAvailable
    case AlreadyHasRide
    case PassengerBlacklisted
    case RidePreparationTimedOut

  final case class RequestRide(pickup: Location,dropoff: Location) extends Command
  case object CheckBalance extends Command
  case object RideAccepted extends Command
  final case class RideRejected(reason: RideRejectionReason) extends Command
  final case class RideCompleted(rideId: Int, paymentSucceeded: Boolean) extends Command
  private final case class BalanceReceived(result: Bank.AccountBalance) extends Command

  def apply(
      id: Int,
      name: String,
      dispatcher: ActorRef[Dispatcher.Command],
      bank: ActorRef[Bank.Command]
  ): Behavior[Command] =
    Behaviors.setup { context =>
      val bankReplyTo = context.messageAdapter[Bank.AccountBalance](
        BalanceReceived.apply
      )

      Behaviors.receiveMessage {
        case RequestRide(pickup, dropoff) =>
          println(s"Passenger $id ($name) requested a ride.")
          dispatcher ! Dispatcher.RequestRide(
            passengerId = id,
            pickup = pickup,
            dropoff = dropoff,
            passenger = context.self)
          Behaviors.same

       case CheckBalance =>
         bank ! Bank.GetPassengerBalance(id, bankReplyTo)
         Behaviors.same

       case BalanceReceived(Bank.AccountBalance(_, Some(balance))) =>
         println(s"$name's account balance is $balance.")
         Behaviors.same

       case BalanceReceived(Bank.AccountBalance(_, None)) =>
         println(s"$name's bank account was not found.")
         Behaviors.same

       case RideAccepted =>
          println(s"$name's ride was accepted.")
          Behaviors.same

        case RideRejected(RideRejectionReason.NoDriverAvailable) =>
          println(s"$name was informed that no driver is available.")
          Behaviors.same

        case RideRejected(RideRejectionReason.AlreadyHasRide) =>
          println(s"$name cannot request another ride while one is active.")
          Behaviors.same

        case RideRejected(RideRejectionReason.PassengerBlacklisted) =>
          println(s"$name's ride was rejected because the passenger is blacklisted.")
          Behaviors.same

        case RideRejected(RideRejectionReason.RidePreparationTimedOut) =>
          println(s"$name's ride was rejected because ride preparation timed out.")
          Behaviors.same

        case RideCompleted(rideId, paymentSucceeded) =>
          val paymentStatus = if paymentSucceeded then "succeeded" else "failed"
          println(s"$name's ride $rideId completed. Payment $paymentStatus.")
          Behaviors.same
      }
    }
