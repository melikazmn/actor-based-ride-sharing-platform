import akka.actor.typed.{ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import actors.{
  Bank,
  Dispatcher,
  Driver,
  Passenger,
  PassengerBlacklist,
  PricingService,
  RideMonitor
}
import models.Location
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

object PassengerApp extends App:

  sealed trait Command
  case object RequestNoDriverRide extends Command
  case object QueryFinalResults extends Command
  final case class BankBalancesReceived(
      result: Try[Bank.Balances]
  ) extends Command
  final case class RideAnalyticsReceived(
      result: Try[RideMonitor.Analytics]
  ) extends Command
  final case class RetryPreparationReceived(
      result: Try[Bank.PreparationResult]
  ) extends Command
  final case class FirstConfirmationReceived(
      result: Try[Bank.PaymentResult]
  ) extends Command
  final case class RetryConfirmationReceived(
      result: Try[Bank.PaymentResult]
  ) extends Command
  final case class RetryTestBalancesReceived(
      result: Try[Bank.Balances]
  ) extends Command

  val rootBehavior = Behaviors.setup[Command] { context =>
    implicit val timeout: Timeout = Timeout(3.seconds)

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

    val retryTestBank = context.spawn(
      Bank(
        initialPassengerBalances = Map(99 -> 50.0),
        initialDriverBalances = Map(99 -> 0.0)
      ),
      "retry-test-bank"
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

    driver1 ! Driver.CheckBalance
    driver2 ! Driver.CheckBalance
    driver3 ! Driver.CheckBalance
    passenger1 ! Passenger.CheckBalance
    passenger2 ! Passenger.CheckBalance
    passenger3 ! Passenger.CheckBalance
    passenger4 ! Passenger.CheckBalance

    passenger1 ! Passenger.RequestRide(
      pickup = Location(4.0, 5.0),
      dropoff = Location(7.0, 9.0)
    )
    passenger3 ! Passenger.RequestRide(
      pickup = Location(1.0, 1.0),
      dropoff = Location(6.0, 8.0)
    )
    passenger2 ! Passenger.RequestRide(
      pickup = Location(2.0, 2.0),
      dropoff = Location(5.0, 5.0)
    )
    context.scheduleOnce(500.millis, context.self, RequestNoDriverRide)
    context.scheduleOnce(5.seconds, context.self, QueryFinalResults)

    context.ask[Bank.Command, Bank.PreparationResult](
      retryTestBank,
      replyTo => Bank.PrepareTransfer(99, 99, 99, 10.0, replyTo)
    ) { result =>
      RetryPreparationReceived(result)
    }

    var balancesReceived = false
    var analyticsReceived = false
    var retryCheckReceived = false

    def stopWhenResultsArrive(): Behavior[Command] =
      if balancesReceived && analyticsReceived && retryCheckReceived then
        Behaviors.stopped
      else Behaviors.same

    Behaviors.receiveMessage {
      case RequestNoDriverRide =>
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

      case RetryPreparationReceived(Success(Bank.TransferPrepared(_))) =>
        context.ask[Bank.Command, Bank.PaymentResult](
          retryTestBank,
          replyTo => Bank.ConfirmTransfer(99, replyTo)
        ) { result =>
          FirstConfirmationReceived(result)
        }
        Behaviors.same

      case RetryPreparationReceived(Success(Bank.TransferRejected(result))) =>
        println(s"Retry check could not prepare payment: ${result.message}")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case RetryPreparationReceived(
            Success(Bank.TransferAlreadyProcessed(result))
          ) =>
        println(s"Retry check was already processed: ${result.message}")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case RetryPreparationReceived(Failure(error)) =>
        println(s"Retry check preparation failed: ${error.getMessage}")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case FirstConfirmationReceived(Success(_)) =>
        println("Simulating a lost confirmation reply; retrying the same payment.")
        context.ask[Bank.Command, Bank.PaymentResult](
          retryTestBank,
          replyTo => Bank.ConfirmTransfer(99, replyTo)
        ) { result =>
          RetryConfirmationReceived(result)
        }
        Behaviors.same

      case FirstConfirmationReceived(Failure(error)) =>
        println(s"Retry check confirmation failed: ${error.getMessage}")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case RetryConfirmationReceived(
            Success(Bank.PaymentResult(99, true, _))
          ) =>
        context.ask[Bank.Command, Bank.Balances](
          retryTestBank,
          replyTo => Bank.GetBalances(replyTo)
        ) { balances =>
          RetryTestBalancesReceived(balances)
        }
        Behaviors.same

      case RetryConfirmationReceived(Success(result)) =>
        println(s"Retry check received unexpected result: ${result.message}")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case RetryConfirmationReceived(Failure(error)) =>
        println(s"Retry check did not receive a result: ${error.getMessage}")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case RetryTestBalancesReceived(Success(balances)) =>
        val chargedOnce =
          balances.passengerBalances.get(99).contains(40.0) &&
            balances.driverBalances.get(99).contains(10.0)
        if chargedOnce then
          println("Retry check passed: the repeated confirmation charged once.")
        else
          println(s"Retry check failed: unexpected balances $balances.")
        retryCheckReceived = true
        stopWhenResultsArrive()

      case RetryTestBalancesReceived(Failure(error)) =>
        println(s"Retry check could not read balances: ${error.getMessage}")
        retryCheckReceived = true
        stopWhenResultsArrive()
    }
  }

  val system = ActorSystem(rootBehavior, "RideSystem")
  Await.result(
    system.whenTerminated,
    scala.concurrent.duration.Duration.Inf
  )
