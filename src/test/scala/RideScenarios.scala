import akka.actor.typed.{ActorRef, ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import actors.{Bank, Dispatcher, Driver, Passenger, PassengerBlacklist, PricingService, RideMonitor}
import models.Location
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.*
import scala.util.{Success, Try}

/** Run with: sbt "Test / runMain RideScenarios" */
object RideScenarios:

  sealed trait Command
  final case class PassengerEvent(test: String, id: Int, message: Passenger.Command) extends Command
  final case class DriverOffer(test: String, id: Int, rideId: Int) extends Command
  final case class Balances(test: String, result: Try[Bank.Balances]) extends Command
  final case class Analytics(test: String, result: Try[RideMonitor.Analytics]) extends Command
  final case class Query(test: String) extends Command
  case object TimedOut extends Command

  final case class DriverSetup(
      id: Int,
      location: Location,
      accepts: Boolean,
      silent: Boolean = false
  )

  final case class Fixture(
      bank: ActorRef[Bank.Command],
      monitor: ActorRef[RideMonitor.Command],
      dispatcher: ActorRef[Dispatcher.Command],
      passengers: Map[Int, ActorRef[Passenger.Command]]
  )

  def main(args: Array[String]): Unit =
    val finished = Promise[Unit]()
    val root = Behaviors.setup[Command] { context =>
      implicit val timeout: Timeout = Timeout(4.seconds)

      def fixture(
          name: String,
          drivers: List[DriverSetup],
          banned: Set[Int],
          passengerIds: List[Int],
          balance: Double = 100.0
      ): Fixture =
        val bank = context.spawn(
          Bank(passengerIds.map(_ -> balance).toMap, drivers.map(_.id -> 0.0).toMap),
          s"$name-bank"
        )
        val monitor = context.spawn(RideMonitor(), s"$name-monitor")
        val blacklist = context.spawn(PassengerBlacklist(banned), s"$name-blacklist")
        val pricing = context.spawn(PricingService(), s"$name-pricing")

        val registrations = drivers.map { d =>
          val actor = context.spawn(
            Behaviors.receiveMessage[Driver.Command] {
              case Driver.OfferRide(rideId, replyTo) =>
                context.self ! DriverOffer(name, d.id, rideId)
                if !d.silent then
                  replyTo ! (if d.accepts then Driver.OfferAccepted else Driver.OfferRejected)
                Behaviors.same
              case _ => Behaviors.same
            },
            s"$name-driver-${d.id}"
          )
          Dispatcher.DriverRegistration(d.id, d.location, actor)
        }

        val dispatcher = context.spawn(
          Dispatcher(registrations, blacklist, pricing, bank, monitor),
          s"$name-dispatcher"
        )
        val passengers = passengerIds.map { id =>
          id -> context.spawn(
            Behaviors.receiveMessage[Passenger.Command] { message =>
              context.self ! PassengerEvent(name, id, message)
              Behaviors.same
            },
            s"$name-passenger-$id"
          )
        }.toMap
        Fixture(bank, monitor, dispatcher, passengers)

      // Scenario 1: Driver 1 rejects. Drivers 2 and 3 are tied, so ID 2 should
      // get the next offer. The $10.50 fare should be paid and monitored.
      val fallback = fixture(
        "fallback",
        List(
          DriverSetup(1, Location(0, 0), accepts = false),
          DriverSetup(2, Location(1, 0), accepts = true),
          DriverSetup(3, Location(-1, 0), accepts = true)
        ),
        Set.empty,
        List(101)
      )
      // Scenario 2: passenger 202 is blacklisted. Passenger 203 has no driver
      // after Driver 1 rejects. Driver 1 should still be tried for passenger 204.
      val rejection = fixture(
        "rejection",
        List(DriverSetup(1, Location(0, 0), accepts = false)),
        Set(202),
        List(202, 203, 204)
      )
      // Scenario 3: one Driver is busy while two requests arrive. Passenger 301
      // has insufficient funds, but should be able to request again afterward.
      val lifecycle = fixture(
        "lifecycle",
        List(DriverSetup(1, Location(0, 0), accepts = true)),
        Set.empty,
        List(301, 302),
        balance = 1.0
      )
      // Scenario 4: Driver 1 never replies; after the ask timeout, Driver 2 accepts.
      val unanswered = fixture(
        "timeout",
        List(
          DriverSetup(1, Location(0, 0), accepts = false, silent = true),
          DriverSetup(2, Location(1, 0), accepts = true)
        ),
        Set.empty,
        List(401)
      )

      var passed = true
      var done = Set.empty[String]
      var passedChecks = Set.empty[String]
      var offers = Map.empty[String, List[(Int, Int)]]
      var lifecycleAccepts = 0
      var lifecycleCompletions = 0
      var fallbackBalanceRead = false
      var fallbackAnalyticsRead = false
      var lifecycleBalanceRead = false
      var lifecycleAnalyticsRead = false

      def check(name: String, ok: Boolean): Unit =
        if ok then
          passedChecks += name
          println(s"PASS: $name")
        else
          passed = false
          println(s"FAIL: $name")

      def request(f: Fixture, id: Int, dropoff: Location): Unit =
        f.dispatcher ! Dispatcher.RequestRide(id, Location(0, 0), dropoff, f.passengers(id))

      def readResults(test: String, f: Fixture): Unit =
        context.ask[Bank.Command, Bank.Balances](f.bank, Bank.GetBalances.apply) {
          result => Balances(test, result)
        }
        context.ask[RideMonitor.Command, RideMonitor.Analytics](f.monitor, RideMonitor.GetAnalytics.apply) {
          result => Analytics(test, result)
        }

      def finish(test: String): Unit =
        val requiredChecks = Map(
          "fallback" -> Set(
            "fallback offer order", "fallback passenger accepted", "fallback payment succeeded",
            "fallback balances", "fallback analytics"
          ),
          "rejection" -> Set(
            "blacklist rejection", "no-driver rejection", "rejecting Driver reused",
            "rejection offer count"
          ),
          "lifecycle" -> Set(
            "first ride accepted", "duplicate passenger rejected", "busy Driver rejected",
            "first ride failed payment", "second ride accepted after completion",
            "second ride failed payment", "lifecycle offer order", "lifecycle balances",
            "lifecycle analytics"
          ),
          "timeout" -> Set("timeout offer order", "timeout fallback accepted")
        )
        val missing = requiredChecks(test) -- passedChecks
        if missing.nonEmpty then
          passed = false
          println(s"FAIL: $test did not check: ${missing.mkString(", ")}")
        done += test
        if done == Set("fallback", "rejection", "lifecycle", "timeout") then
          if passed then
            println("All ride scenarios passed.")
            finished.trySuccess(())
          else finished.tryFailure(new AssertionError("A ride scenario failed"))
          context.system.terminate()

      def offer(test: String, driverId: Int, rideId: Int): Unit =
        val seen = offers.getOrElse(test, Nil) :+ (driverId -> rideId)
        offers = offers.updated(test, seen)
        test match
          case "fallback" =>
            check(
              "fallback offer order",
              seen == List(1 -> 1, 2 -> 1).take(seen.size)
            )
          case "rejection" =>
            check("rejection offer count", seen.map(_._2).distinct.size == seen.size && seen.size <= 2)
          case "lifecycle" =>
            check(
              "lifecycle offer order",
              seen.map(_._2) == List(1, 3).take(seen.size)
            )
          case "timeout" =>
            check("timeout offer order", seen == List(1 -> 1) || seen == List(1 -> 1, 2 -> 1))
          case _ => ()

      // Start Scenario 1. Expected offers: Driver 1, then Driver 2 (tie-break).
      // Expected result: fare 10.50, passenger balance 89.50, driver 2 balance 10.50.
      request(fallback, 101, Location(3, 4))

      // Start Scenario 2. Passenger 202 should get a blacklist rejection without
      // a driver offer. Passenger 203 should get NoDriverAvailable.
      request(rejection, 202, Location(1, 1))
      request(rejection, 203, Location(1, 1))

      // Start Scenario 3. While 301's ride is active, another request from 301
      // should be rejected as AlreadyHasRide, and 302 should find no free Driver.
      request(lifecycle, 301, Location(3, 4))

      // Start Scenario 4. Expect Driver 2 to accept after Driver 1 times out.
      request(unanswered, 401, Location(1, 0))
      context.scheduleOnce(20.seconds, context.self, TimedOut)

      Behaviors.receiveMessage {
        case DriverOffer(test, id, rideId) =>
          offer(test, id, rideId)
          Behaviors.same

        case PassengerEvent("fallback", 101, Passenger.RideAccepted) =>
          check("fallback passenger accepted", true)
          Behaviors.same

        // Scenario 1 ends here. Query the Bank and RideMonitor to verify the totals.
        case PassengerEvent("fallback", 101, Passenger.RideCompleted(rideId, paid)) =>
          check("fallback payment succeeded", rideId == 1 && paid)
          context.scheduleOnce(100.millis, context.self, Query("fallback"))
          Behaviors.same

        case Balances("fallback", Success(b)) =>
          fallbackBalanceRead = true
          check(
            "fallback balances",
            b.passengerBalances.get(101).contains(89.5) &&
              b.driverBalances.get(2).contains(10.5) && b.driverBalances.get(1).contains(0.0)
          )
          if fallbackAnalyticsRead then finish("fallback")
          Behaviors.same

        case Analytics("fallback", Success(a)) =>
          fallbackAnalyticsRead = true
          check("fallback analytics", a.completedRideCount == 1 && a.successfulPaymentRevenue == 10.5)
          if fallbackBalanceRead then finish("fallback")
          Behaviors.same

        // Scenario 2a: a blacklist rejection should happen before any offer.
        case PassengerEvent("rejection", 202, Passenger.RideRejected(reason)) =>
          check("blacklist rejection", reason == Passenger.RideRejectionReason.PassengerBlacklisted && !offers.getOrElse("rejection", Nil).exists(_._2 == 1))
          Behaviors.same

        // Scenario 2b: the rejecting Driver is tried once; now test it on a new ride.
        case PassengerEvent("rejection", 203, Passenger.RideRejected(reason)) =>
          check("no-driver rejection", reason == Passenger.RideRejectionReason.NoDriverAvailable && offers.getOrElse("rejection", Nil) == List(1 -> 2))
          request(rejection, 204, Location(1, 1))
          Behaviors.same

        case PassengerEvent("rejection", 204, Passenger.RideRejected(reason)) =>
          check("rejecting Driver reused", reason == Passenger.RideRejectionReason.NoDriverAvailable && offers.getOrElse("rejection", Nil) == List(1 -> 2, 1 -> 3))
          finish("rejection")
          Behaviors.same

        // Scenario 3: after acceptance, send duplicate and overlapping requests.
        case PassengerEvent("lifecycle", 301, Passenger.RideAccepted) =>
          lifecycleAccepts += 1
          if lifecycleAccepts == 1 then
            check("first ride accepted", true)
            request(lifecycle, 301, Location(1, 0))
            request(lifecycle, 302, Location(1, 0))
          else
            check(
              "second ride accepted after completion",
              lifecycleAccepts == 2 && lifecycleCompletions == 1
            )
          Behaviors.same

        case PassengerEvent("lifecycle", 301, Passenger.RideRejected(reason)) =>
          check("duplicate passenger rejected", reason == Passenger.RideRejectionReason.AlreadyHasRide)
          Behaviors.same

        case PassengerEvent("lifecycle", 302, Passenger.RideRejected(reason)) =>
          check("busy Driver rejected", reason == Passenger.RideRejectionReason.NoDriverAvailable)
          Behaviors.same

        // A failed payment still completes the ride. On the first completion,
        // request again to confirm both passenger and Driver have been released.
        case PassengerEvent("lifecycle", 301, Passenger.RideCompleted(_, paid)) =>
          lifecycleCompletions += 1
          if lifecycleCompletions == 1 then
            check("first ride failed payment", !paid)
            request(lifecycle, 301, Location(3, 4))
          else
            check("second ride failed payment", lifecycleCompletions == 2 && !paid)
            context.scheduleOnce(100.millis, context.self, Query("lifecycle"))
          Behaviors.same

        case Balances("lifecycle", Success(b)) =>
          lifecycleBalanceRead = true
          check("lifecycle balances", b.passengerBalances.get(301).contains(1.0) && b.driverBalances.get(1).contains(0.0))
          if lifecycleAnalyticsRead then finish("lifecycle")
          Behaviors.same

        case Analytics("lifecycle", Success(a)) =>
          lifecycleAnalyticsRead = true
          check("lifecycle analytics", a.completedRideCount == 2 && a.successfulPaymentRevenue == 0.0)
          if lifecycleBalanceRead then finish("lifecycle")
          Behaviors.same

        // Scenario 4 passes only if the offer sequence was Driver 1, then Driver 2.
        case PassengerEvent("timeout", 401, Passenger.RideAccepted) =>
          check("timeout fallback accepted", offers.getOrElse("timeout", Nil) == List(1 -> 1, 2 -> 1))
          finish("timeout")
          Behaviors.same

        case Query("fallback") =>
          readResults("fallback", fallback)
          Behaviors.same
        case Query("lifecycle") =>
          readResults("lifecycle", lifecycle)
          Behaviors.same
        case Balances(_, _) | Analytics(_, _) =>
          passed = false
          Behaviors.same
        case TimedOut =>
          finished.tryFailure(new AssertionError("Ride scenarios timed out"))
          context.system.terminate()
          Behaviors.stopped
        case _ => Behaviors.same
      }
    }

    val system = ActorSystem(root, "RideScenarios")
    try Await.result(finished.future, 22.seconds)
    finally system.terminate()
    Await.result(system.whenTerminated, 5.seconds)
