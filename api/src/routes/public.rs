use crate::error::AppError;
use crate::services::r2::R2Service;
use crate::services::suspend::{
    extract_browser_id, get_browser_suspend, load_suspend_policy, SuspendPolicyDto,
};
use actix_web::{get, web, HttpRequest, HttpResponse};
use chrono::NaiveTime;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize)]
pub struct BusinessHourDto {
    pub day_of_week: i32,
    pub is_closed: bool,
    pub open_time: Option<String>,
    pub close_time: Option<String>,
}

#[derive(Serialize)]
pub struct PublicConfigDto {
    pub store_name: String,
    pub location: String,
    pub wa_number: String,
    pub qris_nmid: String,
    pub qris_image_url: Option<String>,
    pub open_mode: String,
    pub busy_mode: bool,
    pub closed_note: String,
    pub pay_window_minutes: i32,
    pub confirm_window_minutes: i32,
    pub booking_cancel_cutoff_hours: i32,
    pub prep_minutes: i32,
    pub receipt_footer: String,
    pub platform_fee_per_qty_cents: i32,
    pub platform_free_threshold_qty: i32,
    pub platform_is_trial: bool,
    pub suspend_policy: SuspendPolicyDto,
    pub terms_and_conditions_text: Option<String>,
    pub business_hours: Vec<BusinessHourDto>,
}

#[get("/config/public")]
pub async fn get_public_config(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
) -> Result<HttpResponse, AppError> {
    type CfgRow = (
        String,
        String,
        String,
        String,
        Option<String>,
        String,
        bool,
        String,
        i32,
        i32,
        i32,
        i32,
        String,
    );
    let cfg = sqlx::query_as::<_, CfgRow>(
        "SELECT store_name, location, wa_number, qris_nmid, qris_image_key,
                open_mode, busy_mode, closed_note, pay_window_minutes, confirm_window_minutes, booking_cancel_cutoff_hours, prep_minutes, receipt_footer
         FROM store_config LIMIT 1",
    )
    .fetch_one(pool.get_ref())
    .await?;

    let (is_trial, terms_and_conditions_text): (bool, Option<String>) = sqlx::query_as(
        "SELECT is_trial, terms_and_conditions_text FROM platform_config LIMIT 1",
    )
    .fetch_one(pool.get_ref())
    .await?;
    let suspend_policy = load_suspend_policy(pool.get_ref()).await?;
    let fee_per_qty: i32 = 500;
    let free_threshold: i32 = 5;

    let hours_rows = sqlx::query_as::<_, (i32, bool, Option<NaiveTime>, Option<NaiveTime>)>(
        "SELECT day_of_week, is_closed, open_time, close_time FROM business_hours ORDER BY day_of_week",
    )
    .fetch_all(pool.get_ref())
    .await?;

    let business_hours = hours_rows
        .into_iter()
        .map(|(day, closed, open, close)| BusinessHourDto {
            day_of_week: day,
            is_closed: closed,
            open_time: open.map(|t| t.format("%H:%M").to_string()),
            close_time: close.map(|t| t.format("%H:%M").to_string()),
        })
        .collect();

    let qris_image_url = match cfg.4.as_deref() {
        Some(key) if !key.is_empty() => r2.public_asset_url(key).await,
        _ => None,
    };

    Ok(HttpResponse::Ok().json(PublicConfigDto {
        store_name: cfg.0,
        location: cfg.1,
        wa_number: cfg.2,
        qris_nmid: cfg.3,
        qris_image_url,
        open_mode: cfg.5,
        busy_mode: cfg.6,
        closed_note: cfg.7,
        pay_window_minutes: cfg.8,
        confirm_window_minutes: cfg.9,
        booking_cancel_cutoff_hours: cfg.10,
        prep_minutes: cfg.11,
        receipt_footer: cfg.12,
        platform_fee_per_qty_cents: fee_per_qty,
        platform_free_threshold_qty: free_threshold,
        platform_is_trial: is_trial,
        suspend_policy,
        terms_and_conditions_text,
        business_hours,
    }))
}

#[derive(Deserialize)]
pub struct CustomerSuspendQuery {
    pub browser_id: Option<String>,
}

#[get("/customer/suspend")]
pub async fn get_customer_suspend_status(
    req: HttpRequest,
    pool: web::Data<PgPool>,
    query: web::Query<CustomerSuspendQuery>,
) -> Result<HttpResponse, AppError> {
    let policy = load_suspend_policy(pool.get_ref()).await?;
    let browser_id = extract_browser_id(&req).or_else(|| {
        query
            .browser_id
            .as_deref()
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            })
            .map(str::to_string)
    });

    let state = match browser_id.as_deref() {
        Some(bid) => get_browser_suspend(pool.get_ref(), bid).await?,
        None => None,
    };

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "browser_id": browser_id,
        "policy": policy,
        "state": state,
    })))
}

#[derive(Serialize)]
pub struct CategoryDto {
    pub id: Uuid,
    pub slug: String,
    pub label: String,
    pub sort_order: i32,
    pub is_default: bool,
}

#[get("/categories")]
pub async fn get_categories(pool: web::Data<PgPool>) -> Result<HttpResponse, AppError> {
    let rows = sqlx::query_as::<_, (Uuid, String, String, i32, bool)>(
        "SELECT id, slug, label, sort_order, is_default FROM categories ORDER BY sort_order, label",
    )
    .fetch_all(pool.get_ref())
    .await?;

    let list: Vec<CategoryDto> = rows
        .into_iter()
        .map(|(id, slug, label, sort_order, is_default)| CategoryDto {
            id,
            slug,
            label,
            sort_order,
            is_default,
        })
        .collect();

    Ok(HttpResponse::Ok().json(list))
}

#[derive(Serialize)]
pub struct MenuItemDto {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    pub description: String,
    pub detail: String,
    pub price_cents: i32,
    pub category: CategoryRef,
    pub image_url: Option<String>,
    pub image_position: String,
    pub is_spicy: bool,
    pub tag: Option<String>,
    pub available: bool,
    pub stock: Option<i32>,
    pub track_daily_stock: bool,
    pub sold_out_auto: bool,
    pub has_addons: bool,
    pub eligible_addon_ids: Vec<Uuid>,
    pub ingredients: Vec<String>,
}

#[derive(Serialize)]
pub struct CategoryRef {
    pub id: Uuid,
    pub slug: String,
    pub label: String,
}

#[derive(Serialize)]
pub struct AddonDto {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    pub price_cents: i32,
    pub available: bool,
    pub stock: Option<i32>,
    pub track_daily_stock: bool,
    pub sold_out_auto: bool,
    pub shared_stock_role: Option<String>,
    pub description: String,
    pub image_url: String,
    pub is_spicy: bool,
}

#[derive(Serialize)]
pub struct MenuResponseDto {
    pub items: Vec<MenuItemDto>,
    pub addons: Vec<AddonDto>,
}

async fn fetch_menu_items(
    pool: &PgPool,
    r2: &R2Service,
    include_archived: bool,
) -> Result<Vec<MenuItemDto>, AppError> {
    let query = if include_archived {
        r#"
        SELECT m.id, m.slug, m.name, m.description, m.detail, m.price_cents,
               c.id AS cat_id, c.slug AS cat_slug, c.label AS cat_label,
               m.image_object_key, m.image_url_cache, COALESCE(m.image_position, '50% 50%') AS image_position,
               m.is_spicy, m.tag, m.available, m.stock, m.track_daily_stock, m.sold_out_auto,
               EXISTS(SELECT 1 FROM menu_addon_eligibility e WHERE e.menu_item_id = m.id) AS has_addons
        FROM menu_items m
        JOIN categories c ON c.id = m.category_id
        ORDER BY c.sort_order, m.sort_order, m.name
        "#
    } else {
        r#"
        SELECT m.id, m.slug, m.name, m.description, m.detail, m.price_cents,
               c.id AS cat_id, c.slug AS cat_slug, c.label AS cat_label,
               m.image_object_key, m.image_url_cache, COALESCE(m.image_position, '50% 50%') AS image_position,
               m.is_spicy, m.tag, m.available, m.stock, m.track_daily_stock, m.sold_out_auto,
               EXISTS(SELECT 1 FROM menu_addon_eligibility e WHERE e.menu_item_id = m.id) AS has_addons
        FROM menu_items m
        JOIN categories c ON c.id = m.category_id
        WHERE m.is_archived = FALSE
        ORDER BY c.sort_order, m.sort_order, m.name
        "#
    };

    #[derive(sqlx::FromRow)]
    struct MenuRow {
        id: Uuid,
        slug: String,
        name: String,
        description: String,
        detail: String,
        price_cents: i32,
        cat_id: Uuid,
        cat_slug: String,
        cat_label: String,
        image_object_key: Option<String>,
        image_url_cache: Option<String>,
        image_position: String,
        is_spicy: bool,
        tag: Option<String>,
        available: bool,
        stock: Option<i32>,
        track_daily_stock: bool,
        sold_out_auto: bool,
        has_addons: bool,
    }

    let rows = sqlx::query_as::<_, MenuRow>(query).fetch_all(pool).await?;

    let ing_rows = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT menu_item_id, name FROM menu_ingredients ORDER BY sort_order",
    )
    .fetch_all(pool)
    .await?;

    let mut ing_map: std::collections::HashMap<Uuid, Vec<String>> = std::collections::HashMap::new();
    for (mid, name) in ing_rows {
        ing_map.entry(mid).or_default().push(name);
    }

    let elig_rows = sqlx::query_as::<_, (Uuid, Uuid)>(
        "SELECT menu_item_id, addon_id FROM menu_addon_eligibility",
    )
    .fetch_all(pool)
    .await?;

    let mut elig_map: std::collections::HashMap<Uuid, Vec<Uuid>> = std::collections::HashMap::new();
    for (mid, aid) in elig_rows {
        elig_map.entry(mid).or_default().push(aid);
    }

    let items = rows
        .into_iter()
        .map(|r| {
            let image_url = r
                .image_url_cache
                .or_else(|| r.image_object_key.as_deref().map(|k| r2.public_menu_url(k)));
            MenuItemDto {
                id: r.id,
                slug: r.slug,
                name: r.name,
                description: r.description,
                detail: r.detail,
                price_cents: r.price_cents,
                category: CategoryRef {
                    id: r.cat_id,
                    slug: r.cat_slug,
                    label: r.cat_label,
                },
                image_url,
                image_position: r.image_position,
                is_spicy: r.is_spicy,
                tag: r.tag,
                available: r.available,
                stock: r.stock,
                track_daily_stock: r.track_daily_stock,
                sold_out_auto: r.sold_out_auto,
                has_addons: r.has_addons,
                eligible_addon_ids: elig_map.remove(&r.id).unwrap_or_default(),
                ingredients: ing_map.remove(&r.id).unwrap_or_default(),
            }
        })
        .collect();

    Ok(items)
}

async fn fetch_active_addons(pool: &PgPool) -> Result<Vec<AddonDto>, AppError> {
    type AddonRow = (
        Uuid,
        String,
        String,
        i32,
        bool,
        Option<i32>,
        bool,
        bool,
        Option<String>,
        String,
        String,
        bool,
    );
    let rows = sqlx::query_as::<_, AddonRow>(
        "SELECT id, slug, name, price_cents, available, stock, track_daily_stock, sold_out_auto,
                shared_stock_role, description, image_url, is_spicy
         FROM addons
         WHERE is_archived = FALSE
         ORDER BY sort_order, name",
    )
    .fetch_all(pool)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| AddonDto {
            id: r.0,
            slug: r.1,
            name: r.2,
            price_cents: r.3,
            available: r.4,
            stock: r.5,
            track_daily_stock: r.6,
            sold_out_auto: r.7,
            shared_stock_role: r.8,
            description: r.9,
            image_url: r.10,
            is_spicy: r.11,
        })
        .collect())
}

#[get("/menu")]
pub async fn get_menu(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
) -> Result<HttpResponse, AppError> {
    let items = fetch_menu_items(pool.get_ref(), &r2, false).await?;
    let addons = fetch_active_addons(pool.get_ref()).await?;
    Ok(HttpResponse::Ok().json(MenuResponseDto { items, addons }))
}

#[get("/menu/{slug}")]
pub async fn get_menu_detail(
    pool: web::Data<PgPool>,
    r2: web::Data<R2Service>,
    path: web::Path<String>,
) -> Result<HttpResponse, AppError> {
    let slug = path.into_inner();
    let items = fetch_menu_items(pool.get_ref(), &r2, false).await?;
    let item = items
        .into_iter()
        .find(|i| i.slug == slug)
        .ok_or_else(|| AppError::NotFound("Menu tidak ditemukan".into()))?;
    Ok(HttpResponse::Ok().json(item))
}

#[get("/addons")]
pub async fn get_addons(pool: web::Data<PgPool>) -> Result<HttpResponse, AppError> {
    let addons = fetch_active_addons(pool.get_ref()).await?;
    Ok(HttpResponse::Ok().json(addons))
}

#[get("/reviews/public")]
pub async fn get_public_reviews(pool: web::Data<PgPool>) -> Result<HttpResponse, AppError> {
    type RevRow = (
        Uuid,
        i32,
        String,
        String,
        serde_json::Value,
        bool,
        Option<String>,
        Option<chrono::DateTime<chrono::Utc>>,
        chrono::DateTime<chrono::Utc>,
    );
    let rows = sqlx::query_as::<_, RevRow>(
        "SELECT r.id, r.rating, r.comment, o.customer_name, r.menu_ratings,
                r.featured, r.reply, r.replied_at, r.created_at
         FROM reviews r
         JOIN orders o ON o.id = r.order_id
         WHERE r.status = 'published'
         ORDER BY r.featured DESC, r.created_at DESC
         LIMIT 20",
    )
    .fetch_all(pool.get_ref())
    .await?;

    let list: Vec<serde_json::Value> = rows
        .into_iter()
        .map(
            |(id, rating, comment, customer_name, menu_ratings, featured, reply, replied_at, created_at)| {
                serde_json::json!({
                    "id": id,
                    "rating": rating,
                    "comment": comment,
                    "customer_name": customer_name,
                    "menu_ratings": menu_ratings,
                    "featured": featured,
                    "reply": reply,
                    "replied_at": replied_at.map(|d| d.timestamp_millis()),
                    "created_at": created_at.timestamp_millis(),
                })
            },
        )
        .collect();

    Ok(HttpResponse::Ok().json(list))
}

#[get("/floor-plan")]
pub async fn get_floor_plan() -> HttpResponse {
    // Structural SVG geometry of Kantin Lantai 1 & 2 (matching ui-refference/src/lib/floorplan.ts)
    let floors = serde_json::json!([
      {
        "id": 1,
        "label": "Lantai 1",
        "viewBox": "130 78 860 700",
        "walls": [
          "480,97 638,97 638,262 750,423 966,423",
          "155,260 155,423 318,423",
          "372,423 535,423 640,535 640,690",
          "640,745 805,745"
        ],
        "columns": [
          [480,97],[638,97],[155,260],[318,260],[480,260],[638,262],[155,423],[318,423],[480,423],
          [638,423],[805,423],[966,423],[640,583],[805,583],[966,583],[640,745],[805,745]
        ],
        "stalls": [
          [487,97,41,54],[445,170,35,48],[445,218,35,49],[553,97,41,48],[553,145,41,48],[553,193,41,47],
          [155,227,42,41],[155,268,42,41],[155,309,42,41],[155,382,42,41],[197,382,40,41],[237,382,40,41],
          [277,382,41,41],[399,382,41,41],[440,382,40,41],[640,575,42,40],[640,615,42,40],
          [917,496,42,41],[917,537,42,41],[864,584,41,41],[805,657,40,41],[805,698,40,42]
        ],
        "stallPolys": ["480,382 535,382 682,530 682,575 640,575 640,535 535,423 480,423"],
        "landings": [[594,97,48,55],[912,423,54,50]],
        "stairs": [
          {"x":594,"y":152,"w":48,"h":58,"dir":"up"},
          {"x":853,"y":423,"w":59,"h":50,"dir":"right"}
        ],
        "labels": [
          {"x":312,"y":210,"text":"Masuk ⇅"},
          {"x":345,"y":450,"text":"Masuk ⇅"},
          {"x":605,"y":720,"text":"Masuk ⇄","anchor":"end"},
          {"x":652,"y":132,"text":"→ Lantai 2","anchor":"start"},
          {"x":940,"y":400,"text":"Lantai 2 ↑"},
          {"x":722,"y":768,"text":"ONE MART"}
        ],
        "tables": [
          {"n":1,"x":370,"y":253,"w":58,"h":16,"kind":"bench","r":0},
          {"n":2,"x":260,"y":297,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":3,"x":260,"y":340,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":4,"x":364,"y":323,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":5,"x":405,"y":323,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":6,"x":446,"y":323,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":7,"x":487,"y":323,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":8,"x":523,"y":183,"w":18,"h":18,"kind":"round","r":0},
          {"n":9,"x":523,"y":215,"w":18,"h":18,"kind":"round","r":0},
          {"n":10,"x":574,"y":330,"w":50,"h":16,"kind":"chairs","r":-48},
          {"n":11,"x":612,"y":357,"w":50,"h":16,"kind":"chairs","r":-48},
          {"n":12,"x":640,"y":384,"w":50,"h":16,"kind":"chairs","r":-48},
          {"n":13,"x":677,"y":431,"w":50,"h":16,"kind":"chairs","r":-48},
          {"n":14,"x":705,"y":459,"w":50,"h":16,"kind":"chairs","r":-48},
          {"n":15,"x":815,"y":523,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":16,"x":869,"y":511,"w":40,"h":16,"kind":"chairs","r":0},
          {"n":17,"x":869,"y":550,"w":40,"h":16,"kind":"chairs","r":0},
          {"n":18,"x":745,"y":592,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":19,"x":745,"y":633,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":20,"x":745,"y":674,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":21,"x":745,"y":716,"w":58,"h":16,"kind":"chairs","r":0}
        ]
      },
      {
        "id": 2,
        "label": "Lantai 2",
        "viewBox": "228 138 612 568",
        "walls": [
          "493,157 330,157 330,319",
          "330,373 330,533 440,642 600,642",
          "655,642 817,642 817,481"
        ],
        "columns": [
          [330,157],[493,157],[330,319],[493,319],[330,481],[493,481],[655,481],[817,481],
          [493,642],[655,642],[817,642]
        ],
        "stalls": [
          [411,157,41,41],[452,157,41,41],[330,157,42,54],[330,211,42,54],[330,265,42,54],
          [330,373,42,53],[330,426,42,54],[330,480,42,53],[440,603,53,39],[493,603,54,39],
          [547,603,53,39],[655,603,55,39],[710,603,54,39],[777,481,40,54],[777,535,40,54],
          [493,217,40,41],[493,440,40,41],[725,434,41,54]
        ],
        "stallPolys": ["330,533 372,533 440,603 440,642"],
        "landings": [],
        "stairs": [],
        "labels": [
          {"x":268,"y":352,"text":"Lantai 1 ←"},
          {"x":627,"y":690,"text":"↓ Lantai 1"}
        ],
        "home": [764,603,53,39],
        "tables": [
          {"n":1,"x":510,"y":286,"w":14,"h":16,"kind":"single","r":0},
          {"n":2,"x":510,"y":344,"w":14,"h":16,"kind":"single","r":0},
          {"n":3,"x":510,"y":399,"w":14,"h":58,"kind":"bench","r":0},
          {"n":4,"x":437,"y":246,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":5,"x":437,"y":302,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":6,"x":437,"y":354,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":7,"x":437,"y":407,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":8,"x":437,"y":459,"w":58,"h":16,"kind":"chairs","r":0},
          {"n":9,"x":441,"y":506,"w":58,"h":16,"kind":"chairs","r":-22},
          {"n":10,"x":485,"y":542,"w":58,"h":16,"kind":"chairs","r":-58},
          {"n":11,"x":544,"y":546,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":12,"x":597,"y":546,"w":16,"h":58,"kind":"chairs","r":0},
          {"n":13,"x":657,"y":546,"w":16,"h":58,"kind":"bench","r":0},
          {"n":14,"x":698,"y":546,"w":16,"h":58,"kind":"bench","r":0},
          {"n":15,"x":745,"y":561,"w":40,"h":16,"kind":"bench","r":0},
          {"n":16,"x":686,"y":474,"w":40,"h":16,"kind":"bench","r":0},
          {"n":17,"x":624,"y":474,"w":40,"h":16,"kind":"chairs","r":0},
          {"n":18,"x":570,"y":474,"w":40,"h":16,"kind":"bench","r":0}
        ]
      }
    ]);
    HttpResponse::Ok().json(floors)
}
