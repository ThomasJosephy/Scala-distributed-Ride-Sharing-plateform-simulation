# Distributed Ride-Sharing Simulation

A microservice-based ride-sharing platform simulation implemented in Scala using Akka Actors. This project demonstrates actor-based design patterns in a distributed environment.

## Features

* **Core Actor System:** Dedicated actors manage drivers, passengers, dispatching, pricing, and bank transactions.
* **Real-Time Dispatching:** Matches passengers to the nearest available driver and handles ride cancellations dynamically.
* **Dynamic Pricing:** Calculates fares based on distance and specific time constraints.
* **Financial Transactions:** Processes payments and maintains a blacklist for accounts with insufficient funds.
* **Fault Tolerance:** Includes recovery mechanisms to handle actor crashes and restore system state.
* **Concurrency:** Supports multiple concurrent driver and passenger entities generating requests simultaneously.

## How to Run

1. Clone this repository and navigate to the project root.
2. Ensure Scala and sbt are installed on your machine.
3. Run the application to start the concurrent simulation:
   ```bash
   sbt run
