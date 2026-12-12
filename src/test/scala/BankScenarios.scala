import akka.actor.typed.{ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import actors.Bank
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

/**
 * Executable Bank checks, kept separate from the ride simulation in Main.
 * Run with: sbt "Test / runMain BankScenarios"
 */
object BankScenarios extends App:

  sealed trait Command
  final case class Prepared(result: Try[Bank.PreparationResult]) extends Command
  final case class Confirmed(result: Try[Bank.PaymentResult]) extends Command
  final case class DuplicateConfirmed(result: Try[Bank.PaymentResult]) extends Command
  final case class PaidBalances(result: Try[Bank.Balances]) extends Command
  final case class InsufficientFunds(result: Try[Bank.PreparationResult]) extends Command
  final case class RejectedBalances(result: Try[Bank.Balances]) extends Command
  final case class InvalidFare(result: Try[Bank.PreparationResult]) extends Command

  val rootBehavior = Behaviors.setup[Command] { context =>
    implicit val timeout: Timeout = Timeout(3.seconds)
    val bank = context.spawn(
      Bank(
        initialPassengerBalances = Map(1 -> 100.0, 2 -> 1.0, 3 -> 20.0),
        initialDriverBalances = Map(1 -> 0.0, 2 -> 0.0, 3 -> 0.0)
      ),
      "bank-under-check"
    )

    var allPassed = true
    def check(name: String, passed: Boolean, expected: String): Unit =
      if passed then println(s"PASS [$name]: $expected")
      else
        allPassed = false
        println(s"FAIL [$name]: expected $expected")

    def prepareSuccessfulTransfer(): Unit =
      context.ask[Bank.Command, Bank.PreparationResult](
        bank,
        replyTo => Bank.PrepareTransfer(101, 1, 1, 10.0, replyTo)
      )(result => Prepared(result))

    def confirmSuccessfulTransfer(): Unit =
      context.ask[Bank.Command, Bank.PaymentResult](
        bank,
        replyTo => Bank.ConfirmTransfer(101, replyTo)
      )(result => Confirmed(result))

    def repeatConfirmation(): Unit =
      context.ask[Bank.Command, Bank.PaymentResult](
        bank,
        replyTo => Bank.ConfirmTransfer(101, replyTo)
      )(result => DuplicateConfirmed(result))

    def queryPaidBalances(): Unit =
      context.ask[Bank.Command, Bank.Balances](
        bank,
        replyTo => Bank.GetBalances(replyTo)
      )(result => PaidBalances(result))

    // Scenario 1: a valid prepared transfer is confirmed and updates both accounts.
    prepareSuccessfulTransfer()

    Behaviors.receiveMessage {
      case Prepared(Success(Bank.TransferPrepared(_))) =>
        check("successful transfer", passed = true, "valid transfer is prepared")
        confirmSuccessfulTransfer()
        Behaviors.same

      case Prepared(Success(other)) =>
        check("successful transfer", passed = false, s"got $other")
        Behaviors.stopped

      case Prepared(Failure(error)) =>
        check("successful transfer", passed = false, error.getMessage)
        Behaviors.stopped

      case Confirmed(Success(result)) if result.succeeded =>
        check("successful transfer", passed = true, "confirmation succeeds")
        // Scenario 2: replaying the same confirmation must not transfer again.
        repeatConfirmation()
        Behaviors.same

      case Confirmed(Success(result)) =>
        check("successful transfer", passed = false, result.message)
        Behaviors.stopped

      case Confirmed(Failure(error)) =>
        check("successful transfer", passed = false, error.getMessage)
        Behaviors.stopped

      case DuplicateConfirmed(Success(result)) if result.succeeded =>
        check("duplicate confirmation", passed = true, "Bank re-acknowledges it")
        queryPaidBalances()
        Behaviors.same

      case DuplicateConfirmed(Success(result)) =>
        check("duplicate confirmation", passed = false, result.message)
        Behaviors.stopped

      case DuplicateConfirmed(Failure(error)) =>
        check("duplicate confirmation", passed = false, error.getMessage)
        Behaviors.stopped

      case PaidBalances(Success(balances)) =>
        val chargedOnce =
          balances.passengerBalances.get(1).contains(90.0) &&
            balances.driverBalances.get(1).contains(10.0)
        // Scenario 3: assert the duplicate confirmation changed balances only once.
        check("duplicate charge prevention", chargedOnce, "balances are 90.0 and 10.0")
        context.ask[Bank.Command, Bank.PreparationResult](
          bank,
          replyTo => Bank.PrepareTransfer(102, 2, 2, 5.0, replyTo)
        )(result => InsufficientFunds(result))
        Behaviors.same

      case PaidBalances(Failure(error)) =>
        check("duplicate charge prevention", passed = false, error.getMessage)
        Behaviors.stopped

      case InsufficientFunds(Success(Bank.TransferRejected(result))) =>
        // Scenario 4: insufficient funds must reject before changing balances.
        check(
          "insufficient funds",
          result.message == "Insufficient funds.",
          "transfer is rejected for insufficient funds"
        )
        context.ask[Bank.Command, Bank.Balances](
          bank,
          replyTo => Bank.GetBalances(replyTo)
        )(result => RejectedBalances(result))
        Behaviors.same

      case InsufficientFunds(Success(other)) =>
        check("insufficient funds", passed = false, s"got $other")
        Behaviors.stopped

      case InsufficientFunds(Failure(error)) =>
        check("insufficient funds", passed = false, error.getMessage)
        Behaviors.stopped

      case RejectedBalances(Success(balances)) =>
        val unchanged =
          balances.passengerBalances.get(2).contains(1.0) &&
            balances.driverBalances.get(2).contains(0.0)
        check("insufficient funds", unchanged, "neither account balance changed")
        // Scenario 5: invalid fare is rejected as an edge case.
        context.ask[Bank.Command, Bank.PreparationResult](
          bank,
          replyTo => Bank.PrepareTransfer(103, 3, 3, 0.0, replyTo)
        )(result => InvalidFare(result))
        Behaviors.same

      case RejectedBalances(Failure(error)) =>
        check("insufficient funds", passed = false, error.getMessage)
        Behaviors.stopped

      case InvalidFare(Success(Bank.TransferRejected(result))) =>
        check(
          "invalid fare",
          result.message == "Invalid fare.",
          "zero-value transfer is rejected"
        )
        println(if allPassed then "All Bank scenarios passed." else "Some Bank scenarios failed.")
        Behaviors.stopped

      case InvalidFare(Success(other)) =>
        check("invalid fare", passed = false, s"got $other")
        println("Some Bank scenarios failed.")
        Behaviors.stopped

      case InvalidFare(Failure(error)) =>
        check("invalid fare", passed = false, error.getMessage)
        println("Some Bank scenarios failed.")
        Behaviors.stopped
    }
  }

  val system = ActorSystem(rootBehavior, "BankScenarios")
  Await.result(system.whenTerminated, Duration.Inf)
