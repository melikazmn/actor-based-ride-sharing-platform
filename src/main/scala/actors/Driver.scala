package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import models.Location

object Driver:

  sealed trait OfferResponse
  case object OfferAccepted extends OfferResponse
  case object OfferRejected extends OfferResponse

  sealed trait Command
  final case class OfferRide(rideId: Int, replyTo: ActorRef[OfferResponse]) extends Command
  case object RideCompleted extends Command
  case object CheckBalance extends Command
  private final case class BalanceReceived(result: Bank.AccountBalance) extends Command

  def apply(
      id: Int,
      location: Location,
      acceptsRides: Boolean,
      bank: ActorRef[Bank.Command]
  ): Behavior[Command] =
    Behaviors.setup { context =>
      val bankReplyTo = context.messageAdapter[Bank.AccountBalance](
        BalanceReceived.apply
      )
      var isAvailable = true

      Behaviors.receiveMessage {
      case OfferRide(rideId, replyTo) =>
        println(s"Driver $id received an offer for ride $rideId.")
        println(s"Driver location: (${location.x}, ${location.y})")

        if !isAvailable then
          println(s"Driver $id is unavailable and rejected ride $rideId.")
          replyTo ! OfferRejected

        else if acceptsRides then
          println(s"Driver $id accepted ride $rideId.")
          isAvailable = false
          replyTo ! OfferAccepted

        else
          println(s"Driver $id rejected ride $rideId.")
          replyTo ! OfferRejected

        Behaviors.same

     case CheckBalance =>
       bank ! Bank.GetDriverBalance(id, bankReplyTo)
       Behaviors.same

     case BalanceReceived(Bank.AccountBalance(_, Some(balance))) =>
       println(s"Driver $id's account balance is $balance.")
       Behaviors.same

     case BalanceReceived(Bank.AccountBalance(_, None)) =>
       println(s"Driver $id's bank account was not found.")
       Behaviors.same

      case RideCompleted =>
        println(s"Driver $id is available again.")
        isAvailable = true
        Behaviors.same
      }
    }
