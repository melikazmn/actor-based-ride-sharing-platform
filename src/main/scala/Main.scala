import akka.actor.typed.ActorSystem
import actors.{Passenger, Driver}
import models.Location
import actors.Dispatcher
import akka.actor.typed.scaladsl.Behaviors

object PassengerApp extends App:

  val rootBehavior = Behaviors.setup[Nothing] { context =>
    val dispatcher = context.spawn(Dispatcher(), "dispatcher")

    val passenger = context.spawn(
      Passenger("Melika", 50.0, Location(2.0, 3.0), dispatcher),
      "passenger"
    )

    passenger ! Passenger.RequestRide
    Behaviors.empty
  }

  val system = ActorSystem(rootBehavior, "RideSystem")
