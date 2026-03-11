import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.{ActorRef, ActorSystem, Behavior, SupervisorStrategy}
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import akka.util.Timeout
import scala.concurrent.duration.DurationInt
import scala.util.Random

sealed trait Users
sealed trait Message

case class Location(x: Int, y: Int)

case class DriverState(id: String, location: Location, available: Boolean, rating: Float, bankAccount: Long) extends Users
case class Passenger(name: String, rating:Float, bankAccount: Long) extends Users

case class Payment(from: String, to: String, value: Double, replyTo: ActorRef[Message]) extends Message
case class PaymentResult(from: String, success: Boolean) extends Message

// Bank Messages
case class CreateAccount(id: Long, name: String, value: Float) extends Message
case class NewBankAccountSuccess(success: Boolean) extends Message

// BlackList Messages
case class Blacklist(name: String, replyTo: ActorRef[Message]) extends Message
case class BlackListSuccess(success: Boolean) extends Message
case class CheckBlacklistStatus(name: String, replyTo: ActorRef[Message]) extends Message
case class BlackListStatusResult(name: String, isBanned: Boolean) extends Message

// PricingService Messages
case class AskPriceService(from: Location, to: Location, startHour: String, replyTo: ActorRef[Message]) extends Message
case class PriceServiceSuccess(price: Double) extends Message

//Driver Messages
case class RideRequest(namePassenger: String, start_hour: String, from: Location, to: Location, price: Double, passenger: ActorRef[Message], replyTo: ActorRef[Message]) extends Message
case class DriverResponse(distanceFromStart: Int, id: String, available: Boolean, passengerRef: ActorRef[Message], price: Double) extends Message
case class SendDispatcherInfo(driver: ActorRef[Message], id: String, location: Location, available: Boolean) extends Message
case class PassengerPicked(name: String, passengerRef: ActorRef[Message]) extends Message
case class SendLocationUpdate() extends Message
case class CancelRide(id: String, passenger: String) extends Message
case class UpdateLocation() extends Message
case class EndOfRide(id: String, passengerName: String, price: Double, from: Location, to: Location, hour: String, rating: Float) extends Message
case class StopRideByPassenger() extends Message
case class RatingFromPassenger(rating: Int) extends Message

//Passenger Messages
case class AskRide() extends Message
case class AskRideDispatcher(name: String, from: Location, to: Location, hour:String, replyTo: ActorRef[Message]) extends Message
case class DriverFound(id: String) extends Message
case class AskLocationUpdate() extends Message
case class AskDispatcherLocation(id: String, replyTo: ActorRef[Message]) extends Message
case class EndOfRidePassenger(location: Location, rating: Float, replyTo: ActorRef[Message]) extends Message
case class DriverNotFound() extends Message
case class PickedUpPassenger() extends Message
case class PassengerCancelRide(name: String, driverId: String) extends Message
case class DriverCancelRide() extends Message
case class ReservationTimeout() extends Message
case class BookingRejected() extends Message
case class LocationUpdated(newLocation: Location) extends Message
case class RatingDriver(driver: String, driverRating: Int) extends Message

//RideMonitor Messages
case class RecordRide(driverId: String, price: Double, from: Location, to: Location, hour: String) extends Message
case class GetTotalRevenue(replyTo: ActorRef[Message]) extends Message
case class TotalRevenueResult(revenue: Double) extends Message
case class GetMostProfitableDriver(replyTo: ActorRef[Message]) extends Message
case class MostProfitableDriverResult(driverId: String, totalEarned: Double) extends Message
case class GetBusiestLocation(replyTo: ActorRef[Message]) extends Message
case class BusiestLocationResult(location: Location, count: Int) extends Message

case class RideRecorded(driverId: String, price: Double, from: Location, to: Location, hour: String) extends Message
case class RideValidationSuccess(name: String, from: Location, to: Location, hour: String, price: Double, passengerRef: ActorRef[Message]) extends Message

case class Crash() extends Message

object Dispatcher:

  // Central coordinator that manages communication between passengers, drivers, and other services
  def apply(blacklistRef: ActorRef[Message], pricingRef: ActorRef[Message], bankRef: ActorRef[Message], monitorRef: ActorRef[Message]): Behavior[Message] = Behaviors.withTimers { timers =>
    Behaviors.setup { context =>

      var drivers: Map[String, ActorRef[Message]] = Map.empty
      var driversLocation: Map[String, Location] = Map.empty
      var driversAvailable: Map[String, Boolean] = Map.empty

      var passengers: Map[String, ActorRef[Message]] = Map.empty

      Behaviors.receive { (context, message) =>
        message match

          // Handles simulated crashes to test actor supervision and restart
          case Crash() =>
            context.log.error("SYSTEM FAILURE: Dispatcher crashed.")
            throw new RuntimeException("Crash simulated to try out the restart")

          // Handle Drivers Messages
          case SendDispatcherInfo(driver, id, location, available) =>
            drivers = drivers + (id -> driver)
            driversLocation = driversLocation + (id -> location)
            driversAvailable = driversAvailable + (id -> available)

          case CancelRide(id, passenger) =>
            if (passengers.contains(passenger)) {
              passengers(passenger) ! DriverCancelRide()
            }

          // Create a ride request and spawn an anonymous request (to avoid keeping information in memory if the dispatcher crashes)
          case AskRideDispatcher(name, location, destination, hour, passenger) =>
            passengers = passengers + (name -> passenger)
            context.spawnAnonymous(RideRequestHandler(context.self, name, location, destination, hour, passenger, blacklistRef, pricingRef)) // ASK PATTERN
            Behaviors.same

          // Finds the nearest available driver once a ride is asked
          case RideValidationSuccess(name, from, to, hour, price, passengerRef) =>
            var closestDriver = 999999
            var driverId = ""
            val availableDrivers = driversLocation.filter { case (id, available) =>
              driversAvailable.getOrElse(id, false)
            }
            if (availableDrivers.isEmpty) {
              passengerRef ! DriverNotFound()
            } else {
              availableDrivers.foreach { case (id, driverLocation) =>
                val distanceFromPassenger = Math.abs(from.x - driverLocation.x) + Math.abs(from.y - driverLocation.y)
                if (distanceFromPassenger < closestDriver) {
                  closestDriver = distanceFromPassenger
                  driverId = id
                }
              }
              if ((driverId != "") && drivers.contains(driverId)) {
                val driverSelectedRef = drivers(driverId)
                driverSelectedRef ! RideRequest(name, hour, from, to, price, passengerRef, context.self)
              } else {
                passengerRef ! DriverNotFound()
              }
            }
            Behaviors.same

          case PassengerPicked(name, passengerRef) =>
            context.log.info(s"$name got picked by his driver")
            passengerRef ! PickedUpPassenger()
            Behaviors.same

          case DriverResponse(distanceFromStart, id, available, passengerRef, price) =>
            driversAvailable = driversAvailable.updated(id, false)
            passengerRef ! DriverFound(id)
            Behaviors.same

          case AskDispatcherLocation(driverId, replyTo) =>
            if (driversLocation.contains(driverId)) {
              replyTo ! LocationUpdated(driversLocation(driverId))
            }

          case PassengerCancelRide(passengerName, driverId) =>
            context.log.info(s"$passengerName cancelled his ride. Driver $driverId is available again ")
            if (drivers.contains(driverId)) {
              val driver = drivers(driverId)
              driversAvailable = driversAvailable.updated(driverId, true)
              driver ! StopRideByPassenger()
            }
            Behaviors.same

          // Handles the completion of a ride: triggers payment, monitoring, and updates passenger state
          case EndOfRide(id, passenger, currentRidePrice, from, to, hour, rating) =>
            context.log.info(s"Drive is finished. $passenger still have to pay $id $currentRidePrice €.")
            bankRef ! Payment(passenger, id, currentRidePrice, context.self)
            monitorRef ! RecordRide(id, currentRidePrice, from, to, hour)
            if (passengers.contains(passenger)) {
              passengers(passenger) ! EndOfRidePassenger(to, rating, context.self)
            }

          case RatingDriver(driver, ratingDriver) =>
            if (drivers.contains(driver)) {
              drivers(driver) ! RatingFromPassenger(ratingDriver)
            }

          // Processes payment results and send passengers to ban to the blacklist if they failed to pay
          case PaymentResult(passenger, success) =>
            if (success) {
              context.log.info(s"Drive is finished ! $passenger payed the driver")
            } else {
              blacklistRef ! Blacklist(passenger, context.self)
            }

          case BlackListSuccess(success) =>
            if (success) {
              context.log.info(s"A new person has been successfully blacklisted from Uder")
            } else {
              context.log.info(s"This person is already Blacklisted")
            }

          case unknown =>
            context.log.warn(s"Unknown message received in the dispatcher: $unknown")
            Behaviors.same

          Behaviors.same
      }
    }
  }

object RideRequestHandler:

  // Handle the initiation of a ride (the validation of the blacklist, the price)
  def apply(dispatcher: ActorRef[Message], name: String, from: Location, to: Location, hour: String, passengerRef: ActorRef[Message], blacklistService: ActorRef[Message], pricingService: ActorRef[Message]): Behavior[Message] = Behaviors.setup { context =>
    implicit val timeout: akka.util.Timeout = 3.seconds

    context.ask(blacklistService, temporaryRef => CheckBlacklistStatus(name, temporaryRef)) {
      case scala.util.Success(blacklistResult: BlackListStatusResult) => blacklistResult
      case scala.util.Failure(exception) => BookingRejected()
    }

    Behaviors.receive { (context, message) =>
      message match

        case BlackListStatusResult(nameResult, isBanned) =>
          if (isBanned) {
            passengerRef ! BookingRejected()
            Behaviors.stopped
          } else {
            context.ask(pricingService, temporaryRef => AskPriceService(from, to, hour, temporaryRef)) {
              case scala.util.Success(priceResult: PriceServiceSuccess) => priceResult
              case scala.util.Failure(exception) => BookingRejected()
            }
            Behaviors.same
          }

        case PriceServiceSuccess(price) =>
          dispatcher ! RideValidationSuccess(name, from, to, hour, price, passengerRef)

          Behaviors.stopped

        case BookingRejected() =>
          passengerRef ! BookingRejected()
          Behaviors.stopped

        case unknownMessage => Behaviors.same
    }
  }

object PassengerBlackList:
  // Handle a set of banned passengers to prevent passengers who have no money from booking new rides
  def apply(): Behavior[Message] = Behaviors.setup { context =>
    var blackListedPassengers: Set[String] = Set.empty[String]

    Behaviors.receive { (context, message) =>
      message match
        case Blacklist(name, replyTo) =>
          var success: Boolean = false
          if (blackListedPassengers.contains(name)) {
            replyTo ! BlackListSuccess(success)
          } else {
            blackListedPassengers = blackListedPassengers + name
            success = true
            replyTo ! BlackListSuccess(success)
          }
          Behaviors.same

        case CheckBlacklistStatus(name, replyTo) =>
          val isBanned = blackListedPassengers.contains(name)
          replyTo ! BlackListStatusResult(name, isBanned)

          Behaviors.same
    }
  }

object PricingService:
  // Calculates ride price based on distance and applies augmented prices during rush hours
  def apply(): Behavior[Message] = Behaviors.setup { context =>

    Behaviors.receive { (context, message) =>
      message match
        case AskPriceService(from, to, startHour, replyTo) =>
          var hour = startHour.split(":")(0).toInt
          var minutes = startHour.split(":")(1).toInt
          var prices = (Math.abs(from.x - to.x) + Math.abs(from.y - to.y)) * 2   // around 2€ per point on the map
          if ((hour > 7 && hour < 9) || (hour > 16 && hour < 18)) {
            var pricesRush = prices + 0.25 * prices   // during the rush hours, its 25% more expensive
            context.log.info(s"for a ride from $from to $to during rush hours, you will have to pay $prices.")
            replyTo ! PriceServiceSuccess(pricesRush)
          } else {
            context.log.info(s"for a ride from $from to $to during normal hours, you will have to pay $prices.")
            replyTo ! PriceServiceSuccess(prices)
          }
          Behaviors.same
    }
  }

object Bank:
  // Handles financial transactions between passengers and drivers
  def apply(): Behavior[Message] = Behaviors.setup { context =>
    var bank: Map[Long, Double] = Map.empty
    var clientToId: Map[String, Long] = Map.empty

    Behaviors.receive { (context, message) =>
      message match
        case CreateAccount(id, nameClient, value) =>
          var success: Boolean = false
          if (bank.contains(id)) {
            context.log.info("A bank account already exist with this ID")
          } else {
            bank = bank + (id -> value)
            clientToId = clientToId + (nameClient -> id)
            success = true
            context.log.info(s"A new bank account has been created for $nameClient")
          }
          Behaviors.same

        case Payment(from, to, value, replyTo) =>
          if (clientToId.contains(from) && clientToId.contains(to)) {
            var bankAccountIdFrom = clientToId(from)
            var bankAccountIdTo = clientToId(to)

            if (bank.contains(bankAccountIdFrom) && bank.contains(bankAccountIdTo)) {
              var amountPassenger = bank(bankAccountIdFrom)
              var newAmountDriver = bank(bankAccountIdTo) + value
              var newAmountPassenger = bank(bankAccountIdFrom) - value
              if (bank(bankAccountIdFrom) < value) {
                context.log.info(s"Not enough money on your bank account. You have $amountPassenger but you owe the driver $value. Blacklisted.")
                replyTo ! PaymentResult(from, false)
              } else {
                bank = bank + (bankAccountIdTo -> newAmountDriver)
                bank = bank + (bankAccountIdFrom -> newAmountPassenger)
                replyTo ! PaymentResult(from, true)
              }
            } else {
              replyTo ! PaymentResult(from, false)
            }
          } else {
            replyTo ! PaymentResult(from, false)
          }
          Behaviors.same
    }
  }

object UderDriver:
  // Simulates a driver's behavior: moving, accepting rides, and updating status
  def apply(id: String, startLocation: Location, startAvailable: Boolean, startRating: Float, bankAccount: Long, dispatcher: ActorRef[Message]): Behavior[Message] = Behaviors.withTimers { timers =>
    Behaviors.setup { context =>
      val disp = dispatcher
      var available: Boolean = startAvailable
      var location: Location = startLocation
      var passengerName: String = ""
      var hour = ""
      var currentRidePrice: Double = 0
      var currentPassengerRef: ActorRef[Message] = null
      var pickUpPassengerLocation: Location = Location(0, 0)
      var dropPassengerLocation = Location(0, 0)
      var pickedPassenger: Boolean = false
      var rating = startRating
      var totalRatedTime = 1
      val minimalPriceRide = Random.between(5, 25)

      timers.startTimerWithFixedDelay("SendInfoToDispatcher", SendLocationUpdate(), 15.seconds)
      timers.startTimerWithFixedDelay("UpdateLocation", UpdateLocation(), 1.seconds)

      Behaviors.receive { (context, message) =>
        message match
          case RideRequest(name, start_hour, from, to, price, passenger, replyTo) =>
            if (available && price >= minimalPriceRide)
              available = false
              passengerName = name
              currentPassengerRef = passenger
              hour = start_hour
              currentRidePrice = price
              pickUpPassengerLocation = Location(from.x, from.y)
              dropPassengerLocation = Location(to.x, to.y)
              var distanceFromStart = (Math.abs(from.x - location.x) + Math.abs(from.y - location.y))
              context.log.info(s"$id driver accepted to take $name for a ride.")
              replyTo ! DriverResponse(distanceFromStart, id, true, passenger, price)

          case SendLocationUpdate() =>
            dispatcher ! SendDispatcherInfo(context.self, id, location, available)
            Behaviors.same

          case StopRideByPassenger() =>
            available = true
            currentPassengerRef = null
            currentRidePrice = 0
            passengerName = ""
            pickedPassenger = false
            Behaviors.same

          case RatingFromPassenger(ratingDriver) =>
            totalRatedTime += 1
            rating = (((rating * (totalRatedTime - 1)) + ratingDriver) / totalRatedTime).toFloat
            context.log.info(s"New rating for driver $id = $rating.")

          // Updates the driver's coordinates iteratively towards the destination (pickup or drop-off)
          case UpdateLocation() =>
            if (!available) {
              if (!pickedPassenger) {
                var cancelRide: Int = scala.util.Random.nextInt(100)
                if (cancelRide < 2) {
                  dispatcher ! CancelRide(id, passengerName)
                  available = true
                  pickedPassenger = false
                  passengerName = ""
                }
              }
              if (!pickedPassenger && !available) {
                location = updateLocation(location, pickUpPassengerLocation)
              } else {
                location = updateLocation(location, dropPassengerLocation)
              }
              if (pickUpPassengerLocation == location) {
                pickedPassenger = true
                dispatcher ! PassengerPicked(passengerName, currentPassengerRef)
              }
              if (pickedPassenger && (location == dropPassengerLocation)) {
                var passengerRating = scala.util.Random.nextInt(6)
                dispatcher ! EndOfRide(id, passengerName, currentRidePrice, pickUpPassengerLocation, location, hour, passengerRating)
                available = true
                pickedPassenger = false
                passengerName = ""
                currentPassengerRef = null
                currentRidePrice = 0

              }
            }
        Behaviors.same
      }
    }
  }
  // Function to calculate the next step towards a target location
  def updateLocation(actualPosition: Location, goal: Location): Location = {
    if (actualPosition.x > goal.x) {
      if (actualPosition.y > goal.y) {
        var newX = actualPosition.x - 1
        var newY = actualPosition.y - 1
        Location(newX, newY)
      } else if (actualPosition.y < goal.y) {
        var newX = actualPosition.x - 1
        var newY = actualPosition.y + 1
        Location(newX, newY)
      } else {
        var newX = actualPosition.x - 2
        if (Math.abs(actualPosition.x - goal.x) < 2) {
          newX = actualPosition.x - 1
        }
        var newY = actualPosition.y
        Location(newX, newY)
      }
    } else if (actualPosition.x < goal.x){
      if (actualPosition.y > goal.y) {
        var newX = actualPosition.x + 1
        var newY = actualPosition.y - 1
        Location(newX, newY)
      } else if (actualPosition.y < goal.y) {
        var newX = actualPosition.x + 1
        var newY = actualPosition.y + 1
        Location(newX, newY)
      } else {
        var newX = actualPosition.x + 2
        if (Math.abs(actualPosition.x - goal.x) < 2) {
          newX = actualPosition.x + 1
        }
        var newY = actualPosition.y
        Location(newX, newY)
      }
    } else {
      if (actualPosition.y > goal.y) {
        var newY = actualPosition.y - 2
        if (Math.abs(actualPosition.y - goal.y) < 2) {
          newY = actualPosition.y - 1
        }
        var newX = actualPosition.x
        Location(newX, newY)
      } else if (actualPosition.y < goal.y) {
        var newY = actualPosition.y + 2
        if (Math.abs(actualPosition.y - goal.y) < 2) {
          newY = actualPosition.y + 1
        }
        var newX = actualPosition.x
        Location(newX, newY)
      } else {
        actualPosition
      }
    }
  }

object UderPassenger:
  // Simulates a passenger's behavior: requesting rides, waiting for pickup, and rating drivers
  def apply(name: String, startLocation: Location, startRating: Float, bankAccount: Long, dispatcher: ActorRef[Message]): Behavior[Message] = Behaviors.withTimers { timers =>
    Behaviors.setup { context =>
      var location: Location = startLocation
      var ratingPassenger = startRating
      var totalRatings = 1
      var driver = ""
      var inTheCar = false

      timers.startSingleTimer("StartRide", AskRide(), 2.seconds)
      timers.startTimerWithFixedDelay("AskLocation", AskLocationUpdate(), 7.seconds)


      Behaviors.receive { (context, message) =>
        message match
          case AskRide() =>
            if (driver == "") {
              var destination = Location(scala.util.Random.nextInt(20), scala.util.Random.nextInt(20))
              var hour = scala.util.Random.nextInt(24)
              var minute = scala.util.Random.nextInt(60)
              var hourTotal = hour.toString + ":" + minute.toString
              dispatcher ! AskRideDispatcher(name, location, destination, hourTotal, context.self)
              timers.startSingleTimer("ReservationTimeout", ReservationTimeout(), 5.seconds)
              context.log.info(s"$name ask for a ride from (${location.x}, ${location.y}) to (${destination.x}, ${destination.y}).")
            }
            Behaviors.same

          case ReservationTimeout() =>
            if (driver == "") {
              context.self ! AskRide()
            }
            Behaviors.same

          case BookingRejected() =>
            timers.cancel("ReservationTimeout")

          case DriverFound(id) =>
            driver = id
            timers.cancel("ReservationTimeout")

          case PickedUpPassenger() =>
            inTheCar = true

          case DriverNotFound() =>
            context.log.info(s"No driver found for $name. Researching in a few seconds.")
            timers.startSingleTimer("StartRide", AskRide(), 7.seconds)

          case AskLocationUpdate() =>
            val cancelRide = scala.util.Random.nextInt(100)
            if (driver != "" && !inTheCar && cancelRide < 8 ) {
              dispatcher ! PassengerCancelRide(name, driver)
              driver = ""
              timers.startSingleTimer("StartRide", AskRide(), 5.seconds)
            } else if (driver != "") {
              dispatcher ! AskDispatcherLocation(driver, context.self)
            }
          case LocationUpdated(newLocation) =>
            location = newLocation

          case DriverCancelRide() =>
            driver = ""
            inTheCar = false
            context.self ! AskRide()

          case EndOfRidePassenger(newLocation, rating, replyTo) =>
            location = newLocation
            inTheCar = false
            totalRatings += 1
            ratingPassenger = (((ratingPassenger * (totalRatings - 1)) + rating) / totalRatings)
            var driverRating = scala.util.Random.nextInt(6)
            replyTo ! RatingDriver(driver, driverRating)
            context.log.info(s"$name arrived to his destination. New rating is $ratingPassenger on 5.")
            timers.cancel("AskLocation")
            timers.cancel("StartRide")
            Behaviors.stopped

        Behaviors.same
      }
    }
  }

object RideMonitor:
  // Persistent actor that register all rides using Event Sourcing to provide analytics
  def apply(): Behavior[Message] = Behaviors.setup { context =>

    EventSourcedBehavior[Message, Message, List[(String, Double, Location, Location, String)]](
      persistenceId = PersistenceId.ofUniqueId("uder-ride-monitor"),
      emptyState = List.empty,

      commandHandler = { (state, command) =>
        command match
          case RecordRide(driverId, price, from, to, hour) =>
            val event = RideRecorded(driverId, price, from, to, hour)
            Effect.persist(event)

          case GetTotalRevenue(replyTo) =>
            val total = state.map(_._2).sum
            Effect.reply(replyTo)(TotalRevenueResult(total))

          case GetMostProfitableDriver(replyTo) =>
            if (state.isEmpty) {
              Effect.reply(replyTo)(MostProfitableDriverResult("None", 0))
            } else {
              val best = state.groupBy(_._1)
                .map { case (id, list) => (id, list.map(_._2).sum) }
                .maxBy(_._2)
              Effect.reply(replyTo)(MostProfitableDriverResult(best._1, best._2))
            }

          case GetBusiestLocation(replyTo) =>
            if (state.isEmpty) Effect.reply(replyTo)(BusiestLocationResult(Location(0,0), 0))
            else {
              val bestLoc = state.groupBy(_._4)
                .map { case (loc, list) => (loc, list.size) }
                .maxBy(_._2)
              Effect.reply(replyTo)(BusiestLocationResult(bestLoc._1, bestLoc._2))
            }
      },

      eventHandler = { (state, event) =>
        event match
          case RideRecorded(driverId, price, from, to, hour) =>
            val newRide = (driverId, price, from, to, hour)
            val newState = state :+ newRide
            newState
      }
    )
  }

object UderSystem:
  // Actor that start the entire system, spawn the services, the drivers, the passengers
  def apply(): Behavior[Message] = Behaviors.withTimers { timers =>
    Behaviors.setup { context =>
      val blacklist = context.spawn(PassengerBlackList(), "Blacklist")
      val pricing = context.spawn(PricingService(), "Pricing")
      val bank = context.spawn(Bank(), "Bank")
      val rideMonitor = context.spawn(RideMonitor(), "RideMonitor")

      val dispatcherBehavior = Behaviors.supervise(Dispatcher(blacklist, pricing, bank, rideMonitor))
        .onFailure[Exception](SupervisorStrategy.restart)

      val dispatcher = context.spawn(dispatcherBehavior, "Dispatcher")

      var listDrivers: List[(String, Location, Boolean, Float, Long)] = List(("0001", Location(0, 0), true, 5.0f, 413457559), ("0002", Location(10, 10), true, 5.0f, 891875269), ("0003", Location(5, 7), true, 5.0f, 442497493), ("0004", Location(9, 6), true, 5.0f, 711123970), ("0005", Location(1, 20), true, 5.0f, 221057296), ("0006", Location(24, 12), true, 5.0f, 669740351), ("0007", Location(6, 14), true, 5.0f, 747272043), ("0008", Location(8, 1), true, 5.0f, 706415465), ("0009", Location(9, 0), true, 5.0f, 118670911), ("0010", Location(7, 19), true, 5.0f, 830342925))
      var listPassenger: List[(String, Location, Float, Long)] = List(("Alice", Location(2, 2), 5.0f, 306857081), ("Bob", Location(8, 8), 5.0f, 344847744), ("Charlie", Location(15, 15), 5.0f, 977514028), ("David", Location(22, 22), 5.0f, 647104947), ("Eve", Location(35, 35), 5.0f, 863290778), ("Frank", Location(42, 42), 5.0f, 36098593), ("Grace", Location(5, 40), 5.0f, 719860608), ("Heidi", Location(40, 5), 5.0f, 903881462), ("Ivan", Location(10, 30), 5.0f, 375376878), ("Judy", Location(30, 10), 5.0f, 315525004), ("Kevin", Location(1, 50), 5.0f, 398638921), ("Liam", Location(50, 1), 5.0f, 915019082), ("Mike", Location(25, 25), 5.0f, 851923114), ("Nina", Location(12, 38), 5.0f, 202084611), ("Oscar", Location(38, 12), 5.0f, 945857136))

      // Drivers creation
      for driver <- listDrivers do
        bank ! CreateAccount(driver._5, driver._1, 0f)
        context.spawn(UderDriver(s"${driver._1}", driver._2, driver._3, driver._4, driver._5, dispatcher), s"Driver${driver._1}")


      // Passengers creation
      for passenger <- listPassenger do
        bank ! CreateAccount(passenger._4, s"${passenger._1}", 200f)
        context.spawn(UderPassenger(s"${passenger._1}", passenger._2, passenger._3, passenger._4, dispatcher), s"${passenger._1}")

      timers.startSingleTimer("KillDispatcher", Crash(), 20.seconds)

      Behaviors.receiveMessage {
        case Crash() =>
          dispatcher ! Crash()
          Behaviors.same
      }

      Behaviors.empty
    }
  }

object UderApp extends App {
  val system: ActorSystem[Message] = ActorSystem(UderSystem(), "UderSimulation")
}