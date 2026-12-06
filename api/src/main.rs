mod config;
mod db;
mod error;
mod routes;
mod services;

use actix_cors::Cors;
use actix_web::{get, http::header, middleware::Logger, web, App, HttpResponse, HttpServer};
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[get("/health")]
async fn health() -> HttpResponse {
    HttpResponse::Ok().json(serde_json::json!({ "status": "ok" }))
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,api=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cfg = config::AppConfig::from_env().expect("Failed to load configuration from environment");
    let bind_addr = cfg.bind_addr.clone();

    let pool = PgPoolOptions::new()
        .max_connections(cfg.db_max_connections)
        .connect(&cfg.database_url)
        .await
        .expect("Failed to connect to PostgreSQL");

    sqlx::migrate!("../migrations")
        .run(&pool)
        .await
        .expect("Failed to run PostgreSQL migrations");

    db::seed::run_seed_if_needed(&pool)
        .await
        .expect("Failed to run ACID seed");

    let hub = services::redis_ws::RealtimeHub::new(&cfg.redis_url, &cfg.redis_channel)
        .expect("Failed to create Redis Pub/Sub hub");
    let r2 = services::r2::R2Service::new(&cfg);
    let push = services::push::PushService::new(&cfg);

    services::cron::spawn_background_jobs(pool.clone(), r2.clone(), hub.clone(), push.clone());

    tracing::info!("DadarMercon API listening on http://{bind_addr}");

    let cfg_data = web::Data::new(cfg.clone());
    let pool_data = web::Data::new(pool);
    let hub_data = web::Data::new(hub);
    let r2_data = web::Data::new(r2);
    let push_data = web::Data::new(push);

    HttpServer::new(move || {
        let cors_origin = cfg_data.cors_origin.clone();
        let cors = Cors::default()
            .allowed_origin_fn(move |origin, _req_head| {
                let s = origin.to_str().unwrap_or("");
                s == cors_origin
                    || s.starts_with("http://localhost:")
                    || s.starts_with("http://127.0.0.1:")
            })
            .allowed_methods(vec!["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
            .allowed_headers(vec![
                header::AUTHORIZATION,
                header::ACCEPT,
                header::CONTENT_TYPE,
                header::HeaderName::from_static("x-browser-id"),
            ])
            .supports_credentials()
            .max_age(3600);

        App::new()
            .wrap(Logger::default())
            .wrap(cors)
            .app_data(cfg_data.clone())
            .app_data(pool_data.clone())
            .app_data(hub_data.clone())
            .app_data(r2_data.clone())
            .app_data(push_data.clone())
            .service(health)
            .route("/ws", web::get().to(services::redis_ws::ws_handler))
            .service(
                web::scope("/api")
                    .service(health)
                    // Auth
                    .service(routes::auth::login)
                    .service(routes::auth::refresh)
                    .service(routes::auth::logout)
                    // Public
                    .service(routes::public::get_public_config)
                    .service(routes::public::get_customer_suspend_status)
                    .service(routes::public::get_categories)
                    .service(routes::public::get_menu)
                    .service(routes::public::get_menu_detail)
                    .service(routes::public::get_addons)
                    .service(routes::public::get_public_reviews)
                    .service(routes::public::get_floor_plan)
                    // Customer orders, proofs, disputes, reviews
                    .service(routes::orders::create_order)
                    .service(routes::orders::lookup_order_by_ref)
                    .service(routes::orders::get_order)
                    .service(routes::orders::expire_order)
                    .service(routes::orders::cancel_order_by_customer)
                    .service(routes::orders::cancel_booking_by_customer)
                    .service(routes::orders::request_proof_upload_url)
                    .service(routes::orders::confirm_proof)
                    .service(routes::orders::request_customer_refund)
                    .service(routes::orders::request_dispute_proof_upload_url)
                    .service(routes::orders::create_dispute)
                    .service(routes::orders::confirm_dispute_received)
                    .service(routes::orders::create_review)
                    // Push notifications
                    .service(routes::push::get_vapid_key)
                    .service(routes::push::subscribe_push)
                    .service(routes::push::unsubscribe_push)
                    // Kasir & Owner
                    .service(routes::admin::get_config)
                    .service(routes::admin::update_config)
                    .service(routes::admin::request_qris_upload_url)
                    .service(routes::admin::update_business_hours)
                    .service(routes::admin::create_pos_order)
                    .service(routes::admin::export_admin_orders_xlsx)
                    .service(routes::admin::list_admin_orders)
                    .service(routes::admin::update_order_status)
                    .service(routes::admin::extend_order_eta)
                    .service(routes::admin::create_category)
                    .service(routes::admin::update_category)
                    .service(routes::admin::delete_category)
                    .service(routes::admin::list_admin_menu)
                    .service(routes::admin::create_menu_item)
                    .service(routes::admin::update_menu_item)
                    .service(routes::admin::delete_menu_item)
                    .service(routes::admin::restore_menu_item)
                    .service(routes::admin::request_menu_image_upload_url)
                    .service(routes::admin::toggle_menu_availability)
                    .service(routes::admin::create_addon)
                    .service(routes::admin::update_addon)
                    .service(routes::admin::delete_addon)
                    .service(routes::admin::toggle_addon_availability)
                    .service(routes::admin::update_daily_stock)
                    .service(routes::admin::update_stock_tracking)
                    .service(routes::admin::list_daily_purchases)
                    .service(routes::admin::delete_daily_purchase)
                    .service(routes::admin::list_admin_disputes)
                    .service(routes::admin::update_dispute)
                    .service(routes::admin::mark_dispute_sent)
                    .service(routes::admin::complete_wa_refund)
                    .service(routes::admin::list_admin_reviews)
                    .service(routes::admin::update_review)
                    .service(routes::admin::delete_review_and_suspend)
                    .service(routes::admin::list_admin_suspends)
                    .service(routes::admin::reset_admin_suspend)
                    .service(routes::admin::get_admin_analytics)
                    // Superadmin
                    .service(routes::superadmin::get_superadmin_analytics)
                    .service(routes::superadmin::list_billing)
                    .service(routes::superadmin::get_billing_detail)
                    .service(routes::superadmin::request_billing_proof_upload_url)
                    .service(routes::superadmin::mark_billing_paid)
                    .service(routes::superadmin::sync_weekly_billing)
                    .service(routes::superadmin::get_platform_config)
                    .service(routes::superadmin::update_platform_config)
                    .service(routes::superadmin::list_superadmin_suspends)
                    .service(routes::superadmin::manual_suspend_superadmin)
                    .service(routes::superadmin::reset_superadmin_suspend),
            )
    })
    .bind(&bind_addr)?
    .run()
    .await
}
