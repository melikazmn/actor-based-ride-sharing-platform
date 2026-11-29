package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import models.Location

object Dispatcher:

    sealed trait Command

    case class RequestRide(passenger: ActorRef[Passenger.Command]) extends Command

    case class DriverRejected(
        driverName: String,
        passenger: ActorRef[Passenger.Command]
    ) extends Command

    def apply(): Behavior[Command] =
        Behaviors.setup { context =>
            val driver1 = context.spawn(
            Driver("Ali", Location(4.0, 5.0), acceptsRides = true, context.self),
            "driver1"
            )

            val driver2 = context.spawn(
            Driver("Reza", Location(8.0, 2.0), acceptsRides = false, context.self),
            "driver2"
            )

            Behaviors.receiveMessage {

            case RequestRide(passenger) =>
                println("Dispatcher received a ride request")

                driver1 ! Driver.OfferRide(passenger)

                Behaviors.same

            case DriverRejected(driverName, passenger) =>
                println(s"Dispatcher received rejection from $driverName")
                println("Dispatcher trying another driver...")

                driver2 ! Driver.OfferRide(passenger)
                Behaviors.same
            }
    }
