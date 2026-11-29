package actors

import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.Behaviors
import models.Location
import akka.actor.typed.ActorRef

object Driver:

  sealed trait Command

  case class OfferRide(passenger: akka.actor.typed.ActorRef[Passenger.Command])
      extends Command

  def apply(
      name: String,
      location: Location,
      acceptsRides: Boolean,
      dispatcher: ActorRef[Dispatcher.Command]
  ): Behavior[Command] =
    Behaviors.receiveMessage { case OfferRide(passenger) =>
      println(s"$name received a ride offer.")
      println(s"Driver location: (${location.x}, ${location.y})")

      if acceptsRides then
        println(s"$name accepted the ride.")
        passenger ! Passenger.RideAccepted
      else
        println(s"$name rejected the ride.")
        dispatcher ! Dispatcher.DriverRejected(name, passenger)

      Behaviors.same
    }
