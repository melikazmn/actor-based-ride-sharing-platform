import akka.actor.typed.{ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import models.Location
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}
import actors.Bank
import actors.RideMonitor
import actors.Driver
import actors.PassengerBlacklist
import actors.Dispatcher
import actors.PricingService
import actors.Passenger

object PassengerApp extends App:

  sealed trait Command
  case object RequestNoDriverRide extends Command
  case object QueryFinalResults extends Command
  final case class BankBalancesReceived(result: Try[Bank.Balances]) extends Command
  final case class RideAnalyticsReceived(result: Try[RideMonitor.Analytics]) extends Command

  val rootBehavior = Behaviors.setup[Command] { context =>
    implicit val timeout: Timeout = Timeout(3.seconds)

    // =====================================================================
    // SIMULATION SETUP
    // One rejecting Driver, two accepting Drivers, four Passengers, and the
    // Bank, blacklist, pricing, and monitoring actors used by every scenario.
    // =====================================================================
    val bank = context.spawn(
      Bank(
        initialPassengerBalances = Map(
          1 -> 100.0,
          2 -> 100.0,
          3 -> 1.0,
          4 -> 25.0
        ),
        initialDriverBalances = Map(
          1 -> 0.0,
          2 -> 0.0,
          3 -> 0.0
        ),
      ),
      "bank"
    )

    val driver1Id = 1
    val driver1Location = Location(4.0, 5.0)
    val driver1 = context.spawn(
      Driver(driver1Id, driver1Location, acceptsRides = false, bank = bank),
      "driver-1"
    )

    val driver2Id = 2
    val driver2Location = Location(8.0, 2.0)
    val driver2 = context.spawn(
      Driver(driver2Id, driver2Location, acceptsRides = true, bank = bank),
      "driver-2"
    )

    val driver3Id = 3
    val driver3Location = Location(1.0, 1.0)
    val driver3 = context.spawn(
      Driver(driver3Id, driver3Location, acceptsRides = true, bank = bank),
      "driver-3"
    )

    val rideMonitor = context.spawn(RideMonitor(), "ride-monitor")
    val blacklist = context.spawn(
      PassengerBlacklist(Set(2)),
      "passenger-blacklist"
    )
    val pricing = context.spawn(PricingService(), "pricing-service")

    val driverRegistrations = List(
      Dispatcher.DriverRegistration(driver1Id, driver1Location, driver1),
      Dispatcher.DriverRegistration(driver2Id, driver2Location, driver2),
      Dispatcher.DriverRegistration(driver3Id, driver3Location, driver3)
    )

    val dispatcher = context.spawn(
      Dispatcher(driverRegistrations, blacklist, pricing, bank, rideMonitor),
      "dispatcher"
    )

    val passenger1 = context.spawn(
      Passenger(1, "Melika", dispatcher, bank),
      "passenger-1"
    )
    val passenger2 = context.spawn(
      Passenger(2, "Ali", dispatcher, bank),
      "passenger-2"
    )
    val passenger3 = context.spawn(
      Passenger(3, "Sara", dispatcher, bank),
      "passenger-3"
    )
    val passenger4 = context.spawn(
      Passenger(4, "Reza", dispatcher, bank),
      "passenger-4"
    )

    // Show each account's starting balance before the scenarios begin.
    driver1 ! Driver.CheckBalance
    driver2 ! Driver.CheckBalance
    driver3 ! Driver.CheckBalance
    passenger1 ! Passenger.CheckBalance
    passenger2 ! Passenger.CheckBalance
    passenger3 ! Passenger.CheckBalance
    passenger4 ! Passenger.CheckBalance

    // =====================================================================
    // SCENARIO 1: Driver rejection followed by another Driver accepting
    // Melika's closest Driver (Driver 1) rejects. Dispatcher should offer the
    // ride to the next closest available Driver, who accepts and gets paid.
    // =====================================================================
    passenger1 ! Passenger.RequestRide(
      pickup = Location(4.0, 5.0),
      dropoff = Location(7.0, 9.0)
    )
    // =====================================================================
    // SCENARIO 2: Accepted ride with insufficient passenger funds
    // Sara's ride should be accepted and completed, but its fare exceeds her
    // starting balance ($1), so payment should fail without a transfer.
    // =====================================================================
    passenger3 ! Passenger.RequestRide(
      pickup = Location(1.0, 1.0),
      dropoff = Location(6.0, 8.0)
    )
    // =====================================================================
    // SCENARIO 3: Blacklisted passenger
    // Ali's request should be rejected before any Driver receives an offer.
    // =====================================================================
    passenger2 ! Passenger.RequestRide(
      pickup = Location(2.0, 2.0),
      dropoff = Location(5.0, 5.0)
    )
    // =====================================================================
    // SCENARIO 4: No Driver available
    // After 500 ms, Reza requests while the accepting Drivers should be busy.
    // =====================================================================
    context.scheduleOnce(500.millis, context.self, RequestNoDriverRide)

    // Query final balances and analytics after the rides have had time to finish.
    context.scheduleOnce(5.seconds, context.self, QueryFinalResults)

    var balancesReceived = false
    var analyticsReceived = false

    def stopWhenResultsArrive(): Behavior[Command] =
      if balancesReceived && analyticsReceived then
        Behaviors.stopped
      else Behaviors.same

    Behaviors.receiveMessage {
      case RequestNoDriverRide =>
        // The timer is only a trigger; this handler chooses Reza as the passenger.
        passenger4 ! Passenger.RequestRide(
          pickup = Location(5.0, 5.0),
          dropoff = Location(8.0, 8.0)
        )
        Behaviors.same

      case QueryFinalResults =>
        context.ask[Bank.Command, Bank.Balances](
          bank,
          replyTo => Bank.GetBalances(replyTo)
        ) { result =>
          BankBalancesReceived(result)
        }
        context.ask[RideMonitor.Command, RideMonitor.Analytics](
          rideMonitor,
          replyTo => RideMonitor.GetAnalytics(replyTo)
        ) { result =>
          RideAnalyticsReceived(result)
        }
        Behaviors.same

      case BankBalancesReceived(Success(balances)) =>
        println(s"Final passenger balances: ${balances.passengerBalances}")
        println(s"Final driver balances: ${balances.driverBalances}")
        balancesReceived = true
        stopWhenResultsArrive()

      case BankBalancesReceived(Failure(error)) =>
        println(s"Could not read final bank balances: ${error.getMessage}")
        balancesReceived = true
        stopWhenResultsArrive()

      case RideAnalyticsReceived(Success(analytics)) =>
        println(s"Completed rides: ${analytics.completedRideCount}")
        println(
          s"Revenue from successful payments: ${analytics.successfulPaymentRevenue}"
        )
        analyticsReceived = true
        stopWhenResultsArrive()

      case RideAnalyticsReceived(Failure(error)) =>
        println(s"Could not read ride analytics: ${error.getMessage}")
        analyticsReceived = true
        stopWhenResultsArrive()

    }
  }

  val system = ActorSystem(rootBehavior, "RideSystem")
  Await.result(
    system.whenTerminated,
    scala.concurrent.duration.Duration.Inf
  )
