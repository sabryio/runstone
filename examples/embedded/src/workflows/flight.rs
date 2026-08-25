//! Equivalent of `flight-booking/book-flight.workflow.ts` — the Inngest
//! `step.run()` pattern: four independently checkpointed steps where a retry
//! resumes from the first un-checkpointed step.

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowError};

// ── Mock API calls (replace with real clients) ─────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Flight {
    pub flight_number: String,
    pub price: f64,
    pub departure: String,
    pub arrival: String,
}

fn search_flights(origin: &str, destination: &str, date: &str) -> Vec<Flight> {
    let _ = (origin, destination, date);
    vec![
        Flight {
            flight_number: "AA123".into(),
            price: 350.0,
            departure: "08:00".into(),
            arrival: "11:30".into(),
        },
        Flight {
            flight_number: "UA456".into(),
            price: 420.0,
            departure: "14:00".into(),
            arrival: "17:45".into(),
        },
    ]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reservation {
    pub reservation_id: String,
    pub flight_number: String,
    pub seat: String,
    pub price: f64,
    pub pnr: String,
}

fn reserve_seat(flight_number: String, seat: &str) -> Reservation {
    Reservation {
        reservation_id: format!("RES_{}", crate::util::now_millis()),
        flight_number,
        seat: seat.into(),
        price: 350.0,
        pnr: format!("PNR{}", crate::util::rand_suffix(6)),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Payment {
    pub transaction_id: String,
    pub amount: f64,
    pub pnr: String,
    pub status: String,
}

fn charge_card(amount: f64, pnr: &str) -> Payment {
    Payment {
        transaction_id: format!("TXN_{}", crate::util::now_millis()),
        amount,
        pnr: pnr.into(),
        status: "charged".into(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Confirmation {
    pub confirmation_number: String,
    pub reservation_id: String,
    pub status: String,
}

fn confirm_reservation(reservation_id: &str) -> Confirmation {
    Confirmation {
        confirmation_number: format!("CONF{}", crate::util::rand_suffix(8)),
        reservation_id: reservation_id.into(),
        status: "confirmed".into(),
    }
}

// ── Workflow types ─────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct BookFlightInput {
    pub origin: String,
    pub destination: String,
    pub date: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Availability {
    flights: Vec<Flight>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BookingOutput {
    pub success: bool,
    pub trip: TripInfo,
    pub reservation: Reservation,
    pub payment: Payment,
    pub confirmation: Confirmation,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TripInfo {
    pub origin: String,
    pub destination: String,
    pub date: String,
}

pub struct BookFlight;

impl Workflow for BookFlight {
    const NAME: &'static str = "book_flight";
    type Input = BookFlightInput;
    type Output = BookingOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Step 1: search — on crash/retry this returns the cached result.
            let availability: Availability = ctx
                .step("search-availability", || async {
                    ctx.log(&format!(
                        "searching flights: {} → {} on {}",
                        input.origin, input.destination, input.date
                    ));
                    Ok(Availability {
                        flights: search_flights(&input.origin, &input.destination, &input.date),
                    })
                })
                .await?;

            // Step 2: reserve — if the seat lock times out, retry starts here
            // WITHOUT re-running the search.
            let best = availability.flights[0].clone();
            let reservation: Reservation = ctx
                .step("reserve-flight", || async {
                    ctx.log(&format!(
                        "reserving seat 14A on flight {}",
                        best.flight_number
                    ));
                    Ok(reserve_seat(best.flight_number.clone(), "14A"))
                })
                .await?;

            // Step 3: pay — retry starts here without re-searching/re-reserving.
            let reservation2 = reservation.clone();
            let payment: Payment = ctx
                .step("process-payment", || async {
                    ctx.log(&format!("charging card for {}", reservation2.price));
                    Ok(charge_card(reservation2.price, &reservation2.pnr))
                })
                .await?;

            // Step 4: confirm.
            let res_id = reservation.reservation_id.clone();
            let confirmation: Confirmation = ctx
                .step("confirm-booking", || async {
                    ctx.log(&format!("confirming reservation {res_id}"));
                    Ok(confirm_reservation(&res_id))
                })
                .await?;

            Ok(BookingOutput {
                success: true,
                trip: TripInfo {
                    origin: input.origin,
                    destination: input.destination,
                    date: input.date,
                },
                reservation,
                payment,
                confirmation,
            })
        })
    }
}
