//! Equivalent of `parallel-booking/book-trip.workflow.ts` — three bookings run
//! concurrently via `futures::try_join!` over individually checkpointed
//! `ctx.step` futures; a single confirmation step runs after all succeed.
//!
//! Each leg gets its own `Context` clone (`Context` is `Clone` and cheap to
//! share) because the three checkpointed steps execute simultaneously.

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowError};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightBooking {
    booking_id: String,
    flight_id: String,
    status: String,
    price: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotelBooking {
    booking_id: String,
    hotel_id: String,
    status: String,
    price: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarBooking {
    booking_id: String,
    car_id: String,
    status: String,
    price: f64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BookTripInput {
    pub flight_id: String,
    pub hotel_id: String,
    pub car_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TripConfirmation {
    pub confirmation_id: String,
    pub sent_to: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BookTripOutput {
    pub success: bool,
    pub flight: FlightBooking,
    pub hotel: HotelBooking,
    pub car: CarBooking,
    pub confirmation: TripConfirmation,
}

// Each leg is a named checkpointed step on its own Context clone.
async fn book_flight_leg(ctx: &Context, flight_id: String) -> Result<FlightBooking, WorkflowError> {
    let bus = ctx.clone(); // moved into the 'static step future
    ctx.step("book-flight", move || async move {
        bus.log(&format!("booking flight: {flight_id}"));
        Ok(FlightBooking {
            booking_id: format!("FLT_{}", crate::util::now_millis()),
            flight_id,
            status: "confirmed".into(),
            price: 450.0,
        })
    })
    .await
}

async fn book_hotel_leg(ctx: &Context, hotel_id: String) -> Result<HotelBooking, WorkflowError> {
    let bus = ctx.clone();
    ctx.step("book-hotel", move || async move {
        bus.log(&format!("booking hotel: {hotel_id}"));
        Ok(HotelBooking {
            booking_id: format!("HTL_{}", crate::util::now_millis()),
            hotel_id,
            status: "confirmed".into(),
            price: 180.0,
        })
    })
    .await
}

async fn book_car_leg(ctx: &Context, car_id: String) -> Result<CarBooking, WorkflowError> {
    let bus = ctx.clone();
    ctx.step("book-car", move || async move {
        bus.log(&format!("booking car rental: {car_id}"));
        Ok(CarBooking {
            booking_id: format!("CAR_{}", crate::util::now_millis()),
            car_id,
            status: "confirmed".into(),
            price: 75.0,
        })
    })
    .await
}

pub struct BookTrip;

impl Workflow for BookTrip {
    const NAME: &'static str = "book_trip";
    type Input = BookTripInput;
    type Output = BookTripOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Three checkpointed steps running CONCURRENTLY — each records its
            // own step entry, so a failure retries only the failing leg.
            let (flight, hotel, car) = futures::try_join!(
                book_flight_leg(&ctx, input.flight_id),
                book_hotel_leg(&ctx, input.hotel_id),
                book_car_leg(&ctx, input.car_id),
            )?;

            // Single confirmation after all three succeed.
            let total = flight.price + hotel.price + car.price;
            let confirmation: TripConfirmation = ctx
                .step("send-confirmation", || async {
                    ctx.log(&format!("sending trip confirmation email (${total} total)"));
                    Ok(TripConfirmation {
                        confirmation_id: format!("CONF_{}", crate::util::now_millis()),
                        sent_to: "customer@example.com".into(),
                    })
                })
                .await?;
            let _ = total;

            Ok(BookTripOutput {
                success: true,
                flight,
                hotel,
                car,
                confirmation,
            })
        })
    }
}
