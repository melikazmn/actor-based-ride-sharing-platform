package actors

import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.Behaviors
import models.Location
import akka.actor.typed.ActorRef

object Passenger:

  sealed trait Command

  case object RequestRide extends Command
  case object RideAccepted extends Command
  case object RideRejected extends Command

  def apply(
    name: String,
    balance: Double,
    location: Location,
    dispatcher: ActorRef[Dispatcher.Command]
  ): Behavior[Command] =
    Behaviors.setup { context =>
      Behaviors.receiveMessage {
        case RequestRide =>
          println(s"$name requested a ride.")
          dispatcher ! Dispatcher.RequestRide(context.self)
          Behaviors.same

        case RideAccepted =>
          println(s"$name's ride was accepted.")
          Behaviors.same

        case RideRejected =>
          println(s"$name's ride was rejected.")
          Behaviors.same
      }
    }
