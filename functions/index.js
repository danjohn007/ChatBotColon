// =========================================================
// 🌵 CristóbalBot – Chatbot turístico de WhatsApp
// Municipio de Colón, Querétaro
// Node.js 22 · ESM · Firebase Functions · MySQL
// =========================================================

import { onRequest } from "firebase-functions/v2/https";
import { onSchedule } from "firebase-functions/v2/scheduler";
import * as logger from "firebase-functions/logger";
import { defineSecret } from "firebase-functions/params";
import axios from "axios";
import mysql from "mysql2/promise";

// =========================================================
// 🔐 SECRETS
// =========================================================

const VERIFY_TOKEN = defineSecret("VERIFY_TOKEN_COLONBOT");
const WHATSAPP_TOKEN = defineSecret("WHATSAPP_TOKEN_COLONBOT");
const WHATSAPP_PHONE_NUMBER_ID = defineSecret("WHATSAPP_PHONE_NUMBER_ID_COLONBOT");
const DB_HOST = defineSecret("DB_HOST_COLONBOT");
const DB_USER = defineSecret("DB_USER_COLONBOT");
const DB_PASSWORD = defineSecret("DB_PASSWORD_COLONBOT");
const DB_NAME = defineSecret("DB_NAME_COLONBOT");

// =========================================================
// 🗄️ MYSQL POOL (Lazy)
// =========================================================

let pool = null;
function getPool(cfg) {
  if (!pool) {
    pool = mysql.createPool({
      host: cfg.DB_HOST,
      user: cfg.DB_USER,
      password: cfg.DB_PASSWORD,
      database: cfg.DB_NAME,
      waitForConnections: true,
      connectionLimit: 5,
      queueLimit: 0,
      timezone: "Z",
    });
  }
  return pool;
}

// =========================================================
// 📊 CONSTANTES
// =========================================================

const API_BASE = "https://graph.facebook.com/v20.0";

const CAT_EMOJI = {
  1: "🍽️", 2: "🏨", 3: "🍽️", 4: "🏛️", 5: "⭐",
  6: "🍷", 7: "🎨", 8: "🍽️", 9: "⛰️",
};

// ── URL base para las rutas en el mapa ────────────────────

const MAP_BASE_URL = "https://colon.click/mapa";
const MAP_LUGAR_BASE_URL = "https://colon.click/lugar";
const IMAGES_BASE_URL = "https://colon.click/images";

// =========================================================
// 💬 HELPERS WHATSAPP CLOUD API
// =========================================================

async function sendWA(phoneNumberId, token, to, payload) {
  const res = await axios.post(
    `${API_BASE}/${phoneNumberId}/messages`,
    { messaging_product: "whatsapp", to, ...payload },
    {
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
      },
      timeout: 15_000,
    }
  );
  return res;
}

async function markRead(wa, messageId) {
  await axios
    .post(
      `${API_BASE}/${wa.phoneNumberId}/messages`,
      { messaging_product: "whatsapp", status: "read", message_id: messageId },
      {
        headers: {
          Authorization: `Bearer ${wa.token}`,
          "Content-Type": "application/json",
        },
        timeout: 5_000,
      }
    )
    .catch(() => {});
}

async function sendText(wa, to, text) {
  await sendWA(wa.phoneNumberId, wa.token, to, {
    type: "text",
    text: { body: text },
  });
}

async function sendButtons(wa, to, body, buttons) {
  await sendWA(wa.phoneNumberId, wa.token, to, {
    type: "interactive",
    interactive: {
      type: "button",
      body: { text: body },
      action: {
        buttons: buttons.map((b) => ({
          type: "reply",
          reply: { id: b.id, title: b.title.substring(0, 20) },
        })),
      },
    },
  });
}

async function sendList(wa, to, body, buttonText, sections) {
  await sendWA(wa.phoneNumberId, wa.token, to, {
    type: "interactive",
    interactive: {
      type: "list",
      body: { text: body },
      action: {
        button: buttonText.substring(0, 20),
        sections: sections.map((s) => ({
          title: [...s.title].slice(0, 24).join(""),
          rows: s.rows.map((r) => ({
            id: r.id,
            title: [...r.title].slice(0, 24).join(""),
            ...(r.description
              ? { description: [...r.description].slice(0, 72).join("") }
              : {}),
          })),
        })),
      },
    },
  });
}

async function sendLocation(wa, to, lat, lng, name, address) {
  await sendWA(wa.phoneNumberId, wa.token, to, {
    type: "location",
    location: {
      latitude: parseFloat(lat),
      longitude: parseFloat(lng),
      name,
      address: address || "Colón, Querétaro",
    },
  });
}

// =========================================================
// 🔍 EXTRAER INPUT DEL MENSAJE
// =========================================================

function extractInput(msg) {
  if (msg.type === "text") return msg.text.body.trim();
  if (msg.type === "interactive") {
    const ir = msg.interactive;
    if (ir.type === "button_reply") return ir.button_reply.id;
    if (ir.type === "list_reply") return ir.list_reply.id;
  }
  return null;
}

// =========================================================
// 🗃️ SESIÓN (tabla chatbot_sessions)
// =========================================================

async function getSession(db, waId) {
  const [rows] = await db.execute(
    "SELECT * FROM chatbot_sessions WHERE wa_id = ?",
    [waId]
  );
  return rows[0] || null;
}

async function upsertSession(db, waId, state, context) {
  const ctxJson = JSON.stringify(context || {});
  const [existing] = await db.execute(
    "SELECT id FROM chatbot_sessions WHERE wa_id = ?",
    [waId]
  );
  if (existing.length) {
    await db.execute(
      "UPDATE chatbot_sessions SET state = ?, last_message = ? WHERE wa_id = ?",
      [state, ctxJson, waId]
    );
  } else {
    await db.execute(
      "INSERT INTO chatbot_sessions (wa_id, state, last_message) VALUES (?, ?, ?)",
      [waId, state, ctxJson]
    );
  }
}

// =========================================================
//  CONSULTAS (tabla consultas - CRM)
// =========================================================

/**
 * Registrar en la tabla 'consultas' cuando un usuario solicita información
 * de un negocio específico a través del chatbot.
 */
async function registrarSolicitudInfo(db, waId, businessId) {
  try {
    await db.execute(
      `INSERT INTO consultas (wa_id, tipo_accion, business_id, detalle)
       VALUES (?, 'solicitar_informacion', ?, 'Solicitó información del negocio desde el chatbot')`,
      [waId, businessId]
    );
    logger.info(`✅ CONSULTA REGISTRADA: SolicitudInfo - wa_id=${waId}, business_id=${businessId}`);
  } catch (e) {
    logger.warn("Error al registrar consulta solicitar_informacion", e);
  }
}

/**
 * Registrar en la tabla 'consultas' cuando un usuario realiza una
 * compra/reservación en un negocio a través del chatbot.
 */
async function registrarCompraReservacion(db, waId, businessId) {
  try {
    await db.execute(
      `INSERT INTO consultas (wa_id, tipo_accion, business_id, detalle)
       VALUES (?, 'compra_reservacion', ?, 'Realizó una reservación en el negocio desde el chatbot')`,
      [waId, businessId]
    );
    logger.info(`✅ CONSULTA REGISTRADA: CompraReservacion - wa_id=${waId}, business_id=${businessId}`);
  } catch (e) {
    logger.warn("Error al registrar consulta compra_reservacion", e);
  }
}

// =========================================================
//  ANALYTICS
// =========================================================

async function trackEvent(db, businessId, event) {
  await db
    .execute(
      "INSERT INTO analytics (business_id, event, ip, user_agent) VALUES (?, ?, ?, ?)",
      [businessId, event, null, "CristóbalBot/WhatsApp"]
    )
    .catch((e) => logger.warn("analytics insert failed", e));
}

// =========================================================
// 🌵 BIENVENIDA – Saludo + selección de ruta
// =========================================================

async function handleWelcome(wa, db, from) {
  // Obtener las rutas (categorías activas) desde la BD, excluyendo "Puntos de referencia"
  const [routesRaw] = await db.execute(
    `SELECT id, name, slug FROM categories
     WHERE active = 1
       AND LOWER(name) NOT LIKE '%punto%referencia%'
       AND LOWER(name) NOT LIKE '%puntos%referencia%'
     ORDER BY sort_order ASC`
  );

  const routes = routesRaw;

  if (!routes.length) {
    await sendText(wa, from, "😔 No hay rutas disponibles en este momento.");
    return;
  }

  // Obtener conteo de promociones activas y eventos disponibles
  const [promoCount] = await db.execute(
    `SELECT COUNT(*) AS total FROM promotions WHERE type = 'promocion' AND status = 'active' AND approved_by = 1`
  );
  const [eventCount] = await db.execute(
    `SELECT COUNT(*) AS total FROM events WHERE status = 'active' AND bot_authorized = 1`
  );

  const numPromos = promoCount[0]?.total || 0;
  const numEvents = eventCount[0]?.total || 0;

  const body =
    `📲 *¡Hola! Bienvenido a CristoBot Colón* 🌵\n\n` +
    `Soy tu guía turística digital del municipio de ` +
    `*Colón, Querétaro*. 🇲🇽\n\n` +
    `🗺️ Tenemos *${routes.length} rutas turísticas*\n` +
    `que puedes explorar.\n\n` +
    `🎉 Tenemos *${numEvents} eventos* y *${numPromos} promociones*\n\n` +
    `Selecciona la que más te interese 👇\n\n` +
    `_Escribe *ayuda* si necesitas asistencia_`;

  await sendList(wa, from, body, "🧭 Ver Rutas", [
    {
      title: "Rutas turísticas",
      rows: routes.map((r) => {
        const clean = r.name.replace(/^Ruta\s+de(l|\s+la)?\s+/i, "");
        const emoji = CAT_EMOJI[r.id] || "📍";
        // Truncate by Unicode code points (not UTF-16 units) so that emojis
        // like ⛰️ (2 UTF-16 units but 1 code point) don't waste extra space
        const combined = `${emoji}${clean}`;
        const chars = [...combined];
        return {
          id: `route_${r.id}`,
          title: chars.length <= 24 ? combined : chars.slice(0, 24).join(""),
        };
      }),
    },
  ]);

  // Botones adicionales debajo del listado de rutas
  await sendButtons(wa, from, "Otras opciones:", [
    { id: "ver_promociones", title: "🎉 Ver Promociones" },
    { id: "ver_eventos", title: "📅 Ver Eventos" },
  ]);

  await trackEvent(db, null, "chatbot_session");
  await upsertSession(db, from, "welcome", {});
}

// =========================================================
// 🌵 RUTA SELECCIONADA → Link del mapa + negocios activos
// =========================================================

async function handleRouteSelected(wa, db, from, catId, page = 0) {
  // Obtener info de la categoría/ruta desde la BD
  const [catRows] = await db.execute(
    `SELECT id, name, slug FROM categories WHERE id = ? AND active = 1`,
    [catId]
  );
  const cat = catRows[0];
  if (!cat) return;

  const emoji = CAT_EMOJI[cat.id] || "📍";
  const mapLink = `${MAP_BASE_URL}/${cat.slug}`;

  // Mostrar negocios publicados de la categoría activa
  const [businesses] = await db.execute(
    `SELECT b.id, b.name, b.address, b.rating, b.featured
     FROM businesses b
     WHERE b.category_id = ? AND b.estado != 'inactivo'
     ORDER BY b.featured DESC, b.rating DESC`,
    [catId]
  );

  if (!businesses.length) {
    await sendText(
      wa,
      from,
      `😔 Aún no hay lugares registrados en\n` +
        `*${cat.name}*.\n\n` +
        `Escribe *menu* para ver otras rutas.`
    );
    await upsertSession(db, from, "route_selected", { route: catId });
    return;
  }

  const PAGE_SIZE = 9; // 9 items + 1 "Ver más" row = 10 max per WhatsApp list
  const totalPages = Math.ceil(businesses.length / PAGE_SIZE);
  const start = page * PAGE_SIZE;
  const end = start + PAGE_SIZE;
  const pageItems = businesses.slice(start, end);
  const hasMore = end < businesses.length;

  let body =
    `${emoji} *${cat.name}*\n\n` +
    `✅ Encontré *${businesses.length}* lugar(es).\n\n` +
    `Selecciona uno para ver su ficha completa 👇`;

  if (totalPages > 1) {
    body += `\n_Página ${page + 1} de ${totalPages}_`;
  }

  const rows = pageItems.map((b) => ({
    id: `biz_${b.id}`,
    title: b.name.substring(0, 24),
  }));

  await sendList(wa, from, body, "📋 Ver Lugares", [
    { title: cat.name.substring(0, 24), rows },
  ]);

  // Send "Ver más" button if there are more items
  // (button auto-sends the reply when tapped, unlike a list row)
  if (hasMore) {
    await sendButtons(wa, from, "¿Quieres ver más lugares?", [
      { id: `more_biz_${catId}_${page + 1}`, title: "🔍 Ver más lugares" },
    ]);
  }

  await upsertSession(db, from, `route:${catId}`, { route: catId, page });
}



// =========================================================
// 📋 LISTADO DE NEGOCIOS POR CATEGORÍA
// =========================================================

async function handleBusinessList(wa, db, from, catId, ctx, page = 0) {
  const [businesses] = await db.execute(
    `SELECT b.id, b.name, b.address, b.rating, b.featured
     FROM businesses b
     JOIN categories c ON b.category_id = c.id
     WHERE b.category_id = ? AND b.estado != 'inactivo' AND c.active = 1
     ORDER BY b.featured DESC, b.rating DESC`,
    [catId]
  );

  const [catRow] = await db.execute(
    "SELECT name FROM categories WHERE id = ? AND active = 1",
    [catId]
  );
  const catName = catRow[0]?.name || "Categoría";

  if (!businesses.length) {
    await sendText(
      wa,
      from,
      `😔 Aún no hay lugares registrados en *${catName}*.\n\nEscribe *menu* para volver.`
    );
    return;
  }

  const PAGE_SIZE = 9;
  const totalPages = Math.ceil(businesses.length / PAGE_SIZE);
  const start = page * PAGE_SIZE;
  const end = start + PAGE_SIZE;
  const pageItems = businesses.slice(start, end);
  const hasMore = end < businesses.length;

  let body =
    `${CAT_EMOJI[catId] || "📌"} *${catName}*\n\n` +
    `Encontré *${businesses.length}* lugar(es).\n` +
    `Selecciona uno para ver su ficha completa 👇`;

  if (totalPages > 1) {
    body += `\n_Página ${page + 1} de ${totalPages}_`;
  }

  const rows = pageItems.map((b) => ({
    id: `biz_${b.id}`,
    title: b.name.substring(0, 24),
  }));

  await sendList(wa, from, body, "📋 Ver Lugares", [
    { title: catName.substring(0, 24), rows },
  ]);

  // Send "Ver más" button if there are more items
  // (button auto-sends the reply when tapped, unlike a list row)
  if (hasMore) {
    await sendButtons(wa, from, "¿Quieres ver más lugares?", [
      { id: `more_cat_${catId}_${page + 1}`, title: "🔍 Ver más lugares" },
    ]);
  }

  await upsertSession(db, from, `cat:${catId}`, { ...ctx, page });
}

// =========================================================
// 🏢 FICHA DE NEGOCIO (Microprestador)
// =========================================================

async function handleBusinessFicha(wa, db, from, bizId, ctx) {
  const [rows] = await db.execute(
    `SELECT b.*, c.name AS category_name
     FROM businesses b
     JOIN categories c ON b.category_id = c.id
     WHERE b.id = ?`,
    [bizId]
  );
  const biz = rows[0];
  if (!biz) {
    await sendText(
      wa,
      from,
      "❌ No encontré ese lugar. Escribe *menu* para volver."
    );
    return;
  }

  // Amenidades
  const [amenities] = await db.execute(
    `SELECT a.name FROM amenities a
     JOIN business_amenities ba ON a.id = ba.amenity_id
     WHERE ba.business_id = ?`,
    [bizId]
  );

  // ── 1) Enviar imagen de portada si existe ───────────────
  if (biz.cover_image) {
    const imageUrl = `${IMAGES_BASE_URL}/${biz.cover_image}`;
    try {
      await sendWA(wa.phoneNumberId, wa.token, from, {
        type: "image",
        image: { link: imageUrl },
      });
      await new Promise((r) => setTimeout(r, 1500));
    } catch (imgErr) {
      logger.warn("No se pudo enviar imagen de portada", imgErr?.response?.data || imgErr);
    }
  }

  // ── 1.5) Consultar servicios y productos del negocio ──
  const [services] = await db.execute(
    `SELECT id, name, description, price FROM services WHERE business_id = ? ORDER BY name ASC`,
    [bizId]
  );
  const [products] = await db.execute(
    `SELECT id, name, description, price FROM products WHERE business_id = ? ORDER BY name ASC`,
    [bizId]
  );
  const hasServicesOrProducts = services.length > 0 || products.length > 0;

  // ── 2) Construir ficha con descripción e info ──────────
  let card = `${CAT_EMOJI[biz.category_id] || "📌"} *${biz.name}*\n`;
  card += `▸ ${biz.category_name}\n\n`;

  if (biz.description) {
    const short =
      biz.description.length > 300
        ? biz.description.substring(0, 300) + "…"
        : biz.description;
    card += `${short}\n\n`;
  }

  // Slug del nombre del negocio para la URL amigable
  const lugarSlug = biz.name
    .toLowerCase()
    .normalize("NFD").replace(/[\u0300-\u036f]/g, "")
    .replace(/[^a-z0-9\s-]/g, "")
    .trim()
    .replace(/\s+/g, "-")
    .replace(/-+/g, "-");
  card += `Más información en:  ${MAP_LUGAR_BASE_URL}/${lugarSlug}\n`;

  if (biz.address) card += `◦ ${biz.address}\n`;
  if (biz.lat && biz.lng) {
    const lat = parseFloat(biz.lat);
    const lng = parseFloat(biz.lng);
    card += `◦ Maps: https://www.google.com/maps?q=${lat},${lng}\n`;
    card += `◦ Waze: https://waze.com/ul?ll=${lat},${lng}&navigate=yes\n`;
  }

  if (biz.schedule) {
    try {
      const s = JSON.parse(biz.schedule);
      card +=
        `◦ ` +
        Object.entries(s)
          .map(([k, v]) => `${k}: ${v}`)
          .join(" | ") +
        "\n";
    } catch {
      /* schedule no es JSON */
    }
  }

  if (amenities.length) {
    card += `\n*Amenidades:*\n${amenities.map((a) => `  · ${a.name}`).join("\n")}\n\n`;
  }

  await sendText(wa, from, card);

  // ── 3) Botones de acción ───────────────────────────────
  // WhatsApp solo permite hasta 3 botones interactivos.
  // Si hay más opciones (servicios/productos), usamos un listado.
  if (hasServicesOrProducts) {
    const rows = [
      { id: `servprod_${bizId}`, title: "🛠️ Serv. y Productos" },
      { id: `fotos_${bizId}`, title: "📸 Ver Imágenes" },
      { id: `reservar_${bizId}`, title: "📩 Reservar" },
      { id: "go_routes", title: "🔙 Volver" },
    ];

    await sendList(wa, from, "¿Qué deseas hacer?", "📋 Opciones", [
      { title: "Acciones", rows },
    ]);
  } else {
    const buttons = [
      { id: `fotos_${bizId}`, title: "📸 Ver Imágenes" },
      { id: `reservar_${bizId}`, title: "📩 Reservar" },
      { id: "go_routes", title: "🔙 Volver" },
    ];

    await sendButtons(wa, from, "¿Qué deseas hacer?", buttons);
  }

  // ✅ REGISTRAR en tabla consultas: usuario solicitó información del negocio
  await registrarSolicitudInfo(db, from, bizId);

  await trackEvent(db, bizId, "chatbot_view");
  await upsertSession(db, from, `biz:${bizId}`, ctx);
}

// =========================================================
// 🛠️ VER SERVICIOS Y PRODUCTOS
// =========================================================

async function handleServProd(wa, db, from, bizId) {
  const [bizRow] = await db.execute(
    "SELECT name FROM businesses WHERE id = ?",
    [bizId]
  );
  const bizName = bizRow[0]?.name || "Negocio";

  const [services] = await db.execute(
    `SELECT name, description, price FROM services WHERE business_id = ? ORDER BY name ASC`,
    [bizId]
  );

  const [products] = await db.execute(
    `SELECT name, description, price FROM products WHERE business_id = ? ORDER BY name ASC`,
    [bizId]
  );

  let card = `🛠️ *Servicios y Productos de ${bizName}*\n\n`;

  if (services.length) {
    card += `*🔧 SERVICIOS:*\n`;
    for (const s of services) {
      card += `  • *${s.name}*`;
      if (s.price) card += ` — $${parseFloat(s.price).toFixed(2)}`;
      card += `\n`;
      if (s.description) {
        const desc = s.description.length > 150 ? s.description.substring(0, 150) + "…" : s.description;
        card += `    ${desc}\n`;
      }
    }
    card += `\n`;
  }

  if (products.length) {
    card += `*📦 PRODUCTOS:*\n`;
    for (const p of products) {
      card += `  • *${p.name}*`;
      if (p.price) card += ` — $${parseFloat(p.price).toFixed(2)}`;
      card += `\n`;
      if (p.description) {
        const desc = p.description.length > 150 ? p.description.substring(0, 150) + "…" : p.description;
        card += `    ${desc}\n`;
      }
    }
    card += `\n`;
  }

  // Limitar tamaño del mensaje si es muy largo (WhatsApp: 4096 chars aprox)
  if (card.length > 4000) {
    card = card.substring(0, 3990) + "\n\n_... (mensaje truncado)_";
  }

  await sendText(wa, from, card);

  // Botones al final: Ver imágenes, Reservar, Volver
  await sendButtons(wa, from, "¿Qué deseas hacer?", [
    { id: `fotos_${bizId}`, title: "📸 Ver Imágenes" },
    { id: `reservar_${bizId}`, title: "📩 Reservar" },
    { id: "go_routes", title: "🔙 Volver" },
  ]);

  await upsertSession(db, from, `biz:${bizId}`, {});
}

// =========================================================
// ➡️ MÁS OPCIONES DE UN NEGOCIO
// =========================================================

async function handleMoreOptions(wa, db, from, bizId) {
  const [r] = await db.execute(
    "SELECT name FROM businesses WHERE id = ?",
    [bizId]
  );
  const name = r[0]?.name || "Negocio";

  await sendList(
    wa,
    from,
    `➡️ *Más opciones para ${name}*`,
    "📋 Ver Opciones",
    [
      {
        title: "Opciones",
        rows: [
          {
            id: `fotos_${bizId}`,
            title: "📸 Ver Fotos",
            description: "Galería de imágenes",
          },
          {
            id: "go_routes",
            title: "🏠 Menú Principal",
            description: "Volver al inicio",
          },
        ],
      },
    ]
  );
}

// =========================================================
// 📍 UBICACIÓN GPS
// =========================================================

async function handleLocation(wa, db, from, bizId) {
  const [r] = await db.execute(
    "SELECT name, address, lat, lng FROM businesses WHERE id = ?",
    [bizId]
  );
  const b = r[0];
  if (b?.lat && b?.lng) {
    const lat = parseFloat(b.lat);
    const lng = parseFloat(b.lng);
    const googleUrl = `https://www.google.com/maps?q=${lat},${lng}`;
    const wazeUrl = `https://waze.com/ul?ll=${lat},${lng}&navigate=yes`;

    await sendText(
      wa,
      from,
      `📍 *Ubicación de ${b.name}*\n\n` +
        `📍 ${b.address || "Colón, Querétaro"}\n\n` +
        `🗺️ *Google Maps:*\n${googleUrl}\n\n` +
        `🟦 *Waze:*\n${wazeUrl}`
    );
    await trackEvent(db, bizId, "directions_click");
  } else {
    await sendText(
      wa,
      from,
      "❌ Este lugar no tiene ubicación GPS registrada."
    );
  }
}

// =========================================================
// 📞 CONTACTO WHATSAPP DEL NEGOCIO
// =========================================================

async function handleWhatsAppLink(wa, db, from, bizId) {
  const [r] = await db.execute(
    "SELECT name, whatsapp FROM businesses WHERE id = ?",
    [bizId]
  );
  const b = r[0];
  if (b?.whatsapp) {
    const preMsg = encodeURIComponent(
      `Hola, vi tu servicio en CristóbalBot y me interesa saber más sobre ${b.name}`
    );
    await sendText(
      wa,
      from,
      `📞 *Contactar a ${b.name}*\n\n` +
        `Abre este enlace para enviarle un mensaje directo:\n` +
        `👉 https://wa.me/${b.whatsapp}?text=${preMsg}`
    );

    // ✅ REGISTRAR en tabla consultas: usuario hizo compra/reservación
    await registrarCompraReservacion(db, from, bizId);

    await trackEvent(db, bizId, "whatsapp_click");
  } else {
    await sendText(
      wa,
      from,
      "❌ Este negocio no tiene WhatsApp registrado."
    );
  }
}

// =========================================================
// 📸 GALERÍA DE FOTOS
// =========================================================

async function handlePhotos(wa, db, from, bizId) {
  const [br] = await db.execute(
    "SELECT name FROM businesses WHERE id = ?",
    [bizId]
  );
  const biz = br[0];
  if (!biz) return;

  // Obtener fotos extra de la galería (tabla business_images)
  const [images] = await db.execute(
    "SELECT path FROM business_images WHERE business_id = ? ORDER BY id ASC",
    [bizId]
  );

  if (!images.length) {
    await sendText(
      wa,
      from,
      "📸 No hay fotos adicionales para *" + biz.name + "*.\n\nEscribe *hola* para volver a empezar."
    );
    return;
  }

  // Enviar cada foto de la galería
  for (const img of images) {
    const imageUrl = `${IMAGES_BASE_URL}/${img.path}`;
    try {
      await sendWA(wa.phoneNumberId, wa.token, from, {
        type: "image",
        image: { link: imageUrl },
      });
      // Pausa entre imágenes para que WhatsApp las entregue en orden
      await new Promise((r) => setTimeout(r, 1500));
    } catch (imgErr) {
      logger.warn("No se pudo enviar foto de galería", imgErr?.response?.data || imgErr);
    }
  }

  // Mensaje de opiniones antes de los botones
  await sendText(wa, from,
    `Revisa las opiniones de sus visitantes:\n${MAP_BASE_URL}/${bizId}`
  );

  // Botones después de la galería
  await sendButtons(wa, from, "¿Qué deseas hacer?", [
    { id: `reservar_${bizId}`, title: "📩 Reservar" },
    { id: "go_routes", title: "🔙 Regresar" },
  ]);
}



// =========================================================
// 🎉 VER PROMOCIONES
// =========================================================

async function handleVerPromociones(wa, db, from) {
  const [promos] = await db.execute(
    `SELECT p.id, p.title, p.description, p.image, p.price, p.presale_price,
            p.conditions, p.public_url, p.start_date, p.end_date, b.name AS business_name
     FROM promotions p
     LEFT JOIN businesses b ON p.business_id = b.id
     WHERE p.type = 'promocion' AND p.status = 'active' AND p.approved_by = 1
     ORDER BY p.created_at DESC`
  );

  if (!promos.length) {
    await sendText(wa, from, "😔 No hay promociones disponibles en este momento.\n\nEscribe *menu* para volver.");
    return;
  }

  for (const promo of promos) {
    let card = `🎉 *${promo.title}*\n`;
    if (promo.business_name) card += `📍 ${promo.business_name}\n`;
    card += `\n`;

    if (promo.description) {
      const desc = promo.description.length > 300
        ? promo.description.substring(0, 300) + "…"
        : promo.description;
      card += `${desc}\n\n`;
    }

    if (promo.price) card += `💰 Precio: $${parseFloat(promo.price).toFixed(2)}\n`;
    if (promo.presale_price) card += `🏷️ Precio preventa: $${parseFloat(promo.presale_price).toFixed(2)}\n`;

    if (promo.conditions) card += `\n📋 Condiciones: ${promo.conditions}\n`;

    if (promo.start_date) {
      const start = new Date(promo.start_date).toLocaleDateString("es-MX");
      card += `📅 Inicio: ${start}\n`;
    }
    if (promo.end_date) {
      const end = new Date(promo.end_date).toLocaleDateString("es-MX");
      card += `📅 Fin: ${end}\n`;
    }

    // Enviar imagen si existe
    if (promo.image) {
      const imageUrl = `${IMAGES_BASE_URL}/${promo.image}`;
      try {
        await sendWA(wa.phoneNumberId, wa.token, from, {
          type: "image",
          image: { link: imageUrl },
        });
        await new Promise((r) => setTimeout(r, 1500));
      } catch (imgErr) {
        logger.warn("No se pudo enviar imagen de promoción", imgErr?.response?.data || imgErr);
      }
    }

    if (promo.public_url) {
      // Normalizar la URL: reemplazar /landing/promocion por /promocion
      const promoUrl = promo.public_url.replace("/landing/promocion", "/promocion");
      card += `\n🔗 Más información: ${promoUrl}`;
    }

    await sendText(wa, from, card);
    // Pequeña pausa entre promociones
    await new Promise((r) => setTimeout(r, 1000));
  }

  await sendButtons(wa, from, "¿Qué deseas hacer?", [
    { id: "ver_promociones", title: "🎉 Ver Promociones" },
    { id: "ver_eventos", title: "📅 Ver Eventos" },
    { id: "go_routes", title: "🔙 Volver" },
  ]);
}

// =========================================================
// 📅 VER EVENTOS
// =========================================================

async function handleVerEventos(wa, db, from) {
  const [eventos] = await db.execute(
    `SELECT e.id, e.name, e.description, e.price, e.date, e.whatsapp, b.name AS business_name, b.whatsapp AS business_whatsapp
     FROM events e
     LEFT JOIN businesses b ON e.business_id = b.id
     WHERE e.status = 'active' AND e.bot_authorized = 1
     ORDER BY e.date ASC`
  );

  if (!eventos.length) {
    await sendText(wa, from, "😔 No hay eventos disponibles en este momento.\n\nEscribe *menu* para volver.");
    return;
  }

  let card = `📅 *Eventos disponibles*\n\n`;

  for (const evt of eventos) {
    card += `━━━━━━━━━━━━━━━━━━━━━\n`;
    card += `📌 *${evt.name}*\n`;
    if (evt.business_name) card += `📍 ${evt.business_name}\n`;

    if (evt.date) {
      const dateObj = new Date(evt.date);
      const dateStr = dateObj.toLocaleDateString("es-MX", {
        weekday: "long",
        day: "numeric",
        month: "long",
        year: "numeric",
      });
      const timeStr = dateObj.toLocaleTimeString("es-MX", {
        hour: "2-digit",
        minute: "2-digit",
      });
      card += `📅 ${dateStr}\n`;
      card += `⏰ ${timeStr}\n`;
    }

    if (evt.price) card += `💰 Precio: $${parseFloat(evt.price).toFixed(2)}\n`;

    if (evt.description) {
      card += `\n${evt.description.length > 250 ? evt.description.substring(0, 250) + "…" : evt.description}\n`;
    }

    const whatsappNumber = evt.whatsapp || evt.business_whatsapp;
    if (whatsappNumber) {
      card += `Más información: ${whatsappNumber}\n`;
    }

    card += `\n`;
  }

  await sendText(wa, from, card);

  await sendButtons(wa, from, "¿Qué deseas hacer?", [
    { id: "ver_promociones", title: "🎉 Ver Promociones" },
    { id: "ver_eventos", title: "📅 Ver Eventos" },
    { id: "go_routes", title: "🔙 Volver" },
  ]);
}

// =========================================================
// 🛠️ AYUDA
// =========================================================

async function handleTools(wa, from) {
  const text =
    `🛠️ *Ayuda — CristóbalBot*\n` +
    `━━━━━━━━━━━━━━━━━━━━━\n\n` +
    `📌 *Comandos disponibles:*\n` +
    `   • Escribe *hola* para empezar de nuevo\n` +
    `   • Escribe *menu* para ver las rutas\n\n` +
    `🚨 *Emergencias:*\n` +
    `   Llama al *911*\n\n` +
    `   Denuncia Anónima: *089*\n\n` +
    `   Protección Civil: *419 292 0296*\n\n` +
    `📍 *Municipio de Colón, Querétaro*`;
  await sendText(wa, from, text);
}

// =========================================================
// ⭐ RETROALIMENTACIÓN Y CIERRE
// =========================================================

async function handleFeedback(wa, db, from, ctx) {
  await sendButtons(
    wa,
    from,
    `⭐ *¿Te fue útil CristóbalBot?*\n\n` +
      `_Tu opinión nos ayuda a mejorar._`,
    [
      { id: "fb_good", title: "👍 Sí, excelente" },
      { id: "fb_ok", title: "🔄 Regular" },
      { id: "fb_bad", title: "👎 Necesita mejorar" },
    ]
  );
  await upsertSession(db, from, "feedback", ctx);
}

async function handleFeedbackResponse(wa, db, from, input, ctx) {
  if (input === "fb_good") {
    await sendText(
      wa,
      from,
      `🎉 *¡Nos alegra mucho!*\n\n` +
        `Gracias por explorar Colón con CristóbalBot. 💛\n\n` +
        `Escribe *hola* para empezar de nuevo.`
    );
  } else if (input === "fb_ok") {
    await sendText(
      wa,
      from,
      `🔄 *Gracias por tu honestidad.*\n\n` +
        `Escribe *hola* para empezar de nuevo.`
    );
  } else if (input === "fb_bad") {
    await sendText(
      wa,
      from,
      `😔 *Lamentamos eso.*\n\n` +
        `Tomaremos en cuenta tu opinión para mejorar.\n\n` +
        `Escribe *hola* para empezar de nuevo.`
    );
  }
  await trackEvent(db, null, "feedback_" + (input || "").replace("fb_", ""));
  await upsertSession(db, from, "welcome", {});
}

// =========================================================
// 🧠 ROUTER PRINCIPAL – Máquina de estados
// =========================================================

async function handleMessage(wa, db, from, msg, contactName) {
  const input = extractInput(msg);
  if (!input) return;

  const lower = input.toLowerCase();

  // ── Detectar mensaje desde la web: "quiero ver las opciones para X" ──
  const webMatch = lower.match(/quiero ver las opciones para (.+)/i);
  if (webMatch) {
    const searchName = webMatch[1].trim();
    const [bizRows] = await db.execute(
      `SELECT id FROM businesses WHERE LOWER(name) = LOWER(?) AND estado != 'inactivo' LIMIT 1`,
      [searchName]
    );
    if (bizRows.length) {
      await handleBusinessFicha(wa, db, from, bizRows[0].id, {});
      return;
    }
    // Búsqueda parcial si no se encontró exacto
    const [fuzzyRows] = await db.execute(
      `SELECT id, name FROM businesses WHERE LOWER(name) LIKE CONCAT('%', LOWER(?), '%') AND estado != 'inactivo' LIMIT 5`,
      [searchName]
    );
    if (fuzzyRows.length === 1) {
      await handleBusinessFicha(wa, db, from, fuzzyRows[0].id, {});
      return;
    }
    if (fuzzyRows.length > 1) {
      const rows = fuzzyRows.map((b) => ({
        id: `biz_${b.id}`,
        title: b.name.substring(0, 24),
      }));
      await sendList(wa, from, `🔍 Encontré *${fuzzyRows.length}* lugares que coinciden con *"${searchName}"*.\n\nSelecciona uno:`, "📋 Ver Lugares", [
        { title: "Resultados", rows },
      ]);
      await upsertSession(db, from, "welcome", {});
      return;
    }
    // No encontrado → bienvenida
    await sendText(wa, from, `😔 No encontré un lugar llamado *"${searchName}"*.\n\nEscribe *menu* para ver las rutas disponibles.`);
    await upsertSession(db, from, "welcome", {});
    return;
  }

  // ── Comandos globales ──────────────────────────────────
  if (["ayuda", "help", "emergencia", "sos"].includes(lower)) {
    await handleTools(wa, from);
    return;
  }

  // ── Sesión ─────────────────────────────────────────────
  const session = await getSession(db, from);
  const state = session?.state || null;
  let ctx = {};
  try {
    ctx = session?.last_message ? JSON.parse(session.last_message) : {};
  } catch {
    ctx = {};
  }

  // ── "menu" / "inicio" → volver a las rutas ──────────────
  if (["menu", "inicio", "volver"].includes(lower) || input === "go_routes" || input === "go_pmenu") {
    await handleWelcome(wa, db, from);
    return;
  }

  // ── "hola" → bienvenida ────────────────────────────────
  if (
    [
      "hola",
      "hi",
      "hello",
      "buenas",
      "buenos dias",
      "buenas tardes",
      "buenas noches",
    ].includes(lower)
  ) {
    await handleWelcome(wa, db, from);
    return;
  }

  // ── "gracias" / "adios" → retroalimentación ────────────
  if (["gracias", "adios", "adiós", "bye", "chao"].includes(lower)) {
    await handleFeedback(wa, db, from, ctx);
    return;
  }

  // ── Selección de ruta desde cualquier estado ───────────
  if (input.startsWith("route_")) {
    const catId = parseInt(input.replace("route_", ""), 10);
    if (catId) {
      await handleRouteSelected(wa, db, from, catId);
      return;
    }
  }

  // ── Ver promociones desde cualquier estado ────────────
  if (input === "ver_promociones") {
    await handleVerPromociones(wa, db, from);
    return;
  }

  // ── Ver eventos desde cualquier estado ─────────────────
  if (input === "ver_eventos") {
    await handleVerEventos(wa, db, from);
    return;
  }

  // ── Paginación "Ver más lugares..." ────────────────────
  if (input.startsWith("more_biz_")) {
    const parts = input.replace("more_biz_", "").split("_");
    if (parts.length >= 2) {
      const catId = parseInt(parts[0], 10);
      const nextPage = parseInt(parts[1], 10);
      if (catId && !isNaN(nextPage)) {
        await handleRouteSelected(wa, db, from, catId, nextPage);
        return;
      }
    }
  }

  // ═══════════════════════════════════════════════════════
  //  Routing por ESTADO
  // ═══════════════════════════════════════════════════════

  // ── WELCOME (seleccionar ruta) ─────────────────────────
  if (state === "welcome" || !session) {
    await handleWelcome(wa, db, from);
    return;
  }

  // ── ROUTE SELECTED / CAT LIST (seleccionar negocio) ────
  if (state.startsWith("route:") || state === "route_selected" || state.startsWith("cat:")) {
    if (input.startsWith("biz_")) {
      const bizId = parseInt(input.replace("biz_", ""), 10);
      if (bizId) {
        await handleBusinessFicha(wa, db, from, bizId, ctx);
        return;
      }
    }
    // Paginación "Ver más lugares..." desde handleBusinessList
    if (input.startsWith("more_cat_")) {
      const parts = input.replace("more_cat_", "").split("_");
      if (parts.length >= 2) {
        const catId = parseInt(parts[0], 10);
        const nextPage = parseInt(parts[1], 10);
        if (catId && !isNaN(nextPage)) {
          await handleBusinessList(wa, db, from, catId, ctx, nextPage);
          return;
        }
      }
    }
    await handleWelcome(wa, db, from);
    return;
  }

  // ── BUSINESS (acciones sobre un negocio) ───────────────
  if (state.startsWith("biz:")) {
    const bizId = parseInt(state.split(":")[1], 10);

    if (input.startsWith("loc_")) {
      await handleLocation(
        wa,
        db,
        from,
        parseInt(input.replace("loc_", ""), 10)
      );
      return;
    }
    if (input.startsWith("wa_")) {
      await handleWhatsAppLink(
        wa,
        db,
        from,
        parseInt(input.replace("wa_", ""), 10)
      );
      return;
    }
    if (input.startsWith("more_")) {
      await handleMoreOptions(
        wa,
        db,
        from,
        parseInt(input.replace("more_", ""), 10)
      );
      return;
    }
    if (input.startsWith("fotos_")) {
      await handlePhotos(
        wa,
        db,
        from,
        parseInt(input.replace("fotos_", ""), 10)
      );
      return;
    }
    if (input.startsWith("reservar_")) {
      await handleWhatsAppLink(
        wa,
        db,
        from,
        parseInt(input.replace("reservar_", ""), 10)
      );
      return;
    }
    // ── Ver servicios y productos ────────────────────────
    if (input.startsWith("servprod_")) {
      await handleServProd(
        wa,
        db,
        from,
        parseInt(input.replace("servprod_", ""), 10)
      );
      return;
    }

    if (input.startsWith("biz_")) {
      await handleBusinessFicha(
        wa,
        db,
        from,
        parseInt(input.replace("biz_", ""), 10),
        ctx
      );
      return;
    }
    if (input === "go_routes") {
      await handleWelcome(wa, db, from);
      return;
    }
    await handleBusinessFicha(wa, db, from, bizId, ctx);
    return;
  }



  // ── FEEDBACK ───────────────────────────────────────────
  if (state === "feedback") {
    await handleFeedbackResponse(wa, db, from, input, ctx);
    return;
  }

  // ── FALLBACK ───────────────────────────────────────────
  await handleWelcome(wa, db, from);
}

// =========================================================
// 🔥 PROCESAR STATUSES (tabla mensajes_envios)
// =========================================================
// Actualiza mensajes_envios según el estado reportado por Meta:
//   sent, delivered, read, failed
// Se mapean a los valores reales del ENUM de la columna 'estado':
//   sent → enviado, delivered → entregado, read → leido, failed → error
// Si el estado es failed, guarda también errors[0] { code, title, message }
// concatenados en la columna detalle_error.

// Mapeo de estados de Meta → valores válidos del ENUM de mensajes_envios.estado
const META_STATUS_TO_ESTADO = {
  sent: "enviado",
  delivered: "entregado",
  read: "leido",
  failed: "error",
};

async function handleStatuses(db, statuses) {
  for (const status of statuses ?? []) {
    const wamid = status?.id;
    if (!wamid) continue;

    const reported = status?.status;
    const estado = META_STATUS_TO_ESTADO[reported];
    if (!estado) {
      logger.warn(`⚠️ Webhook: estado desconocido '${reported}' (wamid=${wamid})`);
      continue;
    }

    if (reported === "failed") {
      const err = status?.errors?.[0];
      const detalle = err
        ? `${err.code ?? ""} | ${err.title ?? ""} | ${err.message ?? ""}`
            .replace(/\s*\|\s*/g, " | ")
            .trim()
        : "";
      await db.execute(
        `UPDATE mensajes_envios
         SET estado = ?, detalle_error = ?, actualizado_en = NOW()
         WHERE meta_message_id = ?`,
        [estado, detalle, wamid]
      );
      logger.info(`🔴 Webhook: wamid=${wamid} → estado=${estado} detalle_error="${detalle}"`);
    } else {
      await db.execute(
        `UPDATE mensajes_envios
         SET estado = ?, actualizado_en = NOW()
         WHERE meta_message_id = ?`,
        [estado, wamid]
      );
      logger.info(`✅ Webhook: wamid=${wamid} → estado=${estado} (reportado: ${reported})`);
    }
  }
}

// =========================================================
// 🚀 WEBHOOK PRINCIPAL – Firebase Function
// =========================================================

export const whatsappWebhookColonBot = onRequest(
  {
    cors: true,
    region: "us-central1",
    secrets: [
      VERIFY_TOKEN,
      WHATSAPP_TOKEN,
      WHATSAPP_PHONE_NUMBER_ID,
      DB_HOST,
      DB_USER,
      DB_PASSWORD,
      DB_NAME,
    ],
  },
  async (req, res) => {
    const cfg = {
      VERIFY_TOKEN: VERIFY_TOKEN.value(),
      WHATSAPP_TOKEN: WHATSAPP_TOKEN.value(),
      WHATSAPP_PHONE_NUMBER_ID: WHATSAPP_PHONE_NUMBER_ID.value(),
      DB_HOST: DB_HOST.value(),
      DB_USER: DB_USER.value(),
      DB_PASSWORD: DB_PASSWORD.value(),
      DB_NAME: DB_NAME.value(),
    };

    // ── GET: Verificación de Meta ────────────────────────
    if (req.method === "GET") {
      const mode = req.query["hub.mode"];
      const token = req.query["hub.verify_token"];
      const challenge = req.query["hub.challenge"];
      return mode === "subscribe" && token === cfg.VERIFY_TOKEN
        ? res.status(200).send(challenge)
        : res.sendStatus(403);
    }

    // ── POST: Mensajes entrantes y statuses ─────────────
    try {
      const body = req.body;
      logger.info("Webhook body", body);

      const db = getPool(cfg);
      const wa = {
        token: cfg.WHATSAPP_TOKEN,
        phoneNumberId: cfg.WHATSAPP_PHONE_NUMBER_ID,
      };

      // ── value.statuses[] → sent / delivered / read / failed ──
      const statuses = body?.entry?.[0]?.changes?.[0]?.value?.statuses;
      if (Array.isArray(statuses) && statuses.length) {
        await handleStatuses(db, statuses);
        return res.sendStatus(200);
      }

      const messages = body?.entry?.[0]?.changes?.[0]?.value?.messages;
      const from = messages?.[0]?.from;
      if (!messages || !from) return res.sendStatus(200);

      const msg = messages[0];
      if (!msg || !["text", "interactive"].includes(msg.type)) {
        return res.sendStatus(200);
      }

      const contactName =
        body?.entry?.[0]?.changes?.[0]?.value?.contacts?.[0]?.profile?.name;

      await markRead(wa, msg.id);
      await handleMessage(wa, db, from, msg, contactName);

      return res.sendStatus(200);
    } catch (err) {
      logger.error("Error webhook:", err?.response?.data || err);
      return res.sendStatus(200);
    }
  }
);

// =========================================================
// ⏰ REVISAR PROMOTION_SENDS (Cada 5 minutos)
// =========================================================
// Función programada que se ejecuta cada 5 minutos.
// Detecta nuevas filas en promotion_sends donde confirmado IS NULL
// (señales insertadas por el sitio web) y las procesa:
//   1. Obtiene los datos de la promoción (incluye business_name)
//   2. Construye el mensaje con el nombre del negocio
//   3. Obtiene los destinatarios (wa_id) directamente de las filas señal
//   4. Envía la imagen y el mensaje de WhatsApp
//   5. Marca las filas como confirmadas (confirmado = NOW())

export const checkPromotionSends = onSchedule(
  {
    schedule: "every 5 minutes",
    region: "us-central1",
    secrets: [
      WHATSAPP_TOKEN,
      WHATSAPP_PHONE_NUMBER_ID,
      DB_HOST,
      DB_USER,
      DB_PASSWORD,
      DB_NAME,
    ],
    timeoutSeconds: 540, // 9 minutos máximo (más que el intervalo de 5 min)
  },
  async (event) => {
    const cfg = {
      WHATSAPP_TOKEN: WHATSAPP_TOKEN.value(),
      WHATSAPP_PHONE_NUMBER_ID: WHATSAPP_PHONE_NUMBER_ID.value(),
      DB_HOST: DB_HOST.value(),
      DB_USER: DB_USER.value(),
      DB_PASSWORD: DB_PASSWORD.value(),
      DB_NAME: DB_NAME.value(),
    };

    const db = getPool(cfg);
    const wa = {
      token: cfg.WHATSAPP_TOKEN,
      phoneNumberId: cfg.WHATSAPP_PHONE_NUMBER_ID,
    };

    try {
      // ── 1) Detectar lotes señal (confirmado IS NULL) ─────────
      const [signalRows] = await db.execute(
        `SELECT promotion_id, sent_at, COUNT(*) AS filas
         FROM promotion_sends
         WHERE confirmado IS NULL AND sent_via = 'whatsapp'
         GROUP BY promotion_id, sent_at
         ORDER BY sent_at ASC`
      );

      if (!signalRows.length) {
        logger.info("⏰ checkPromotionSends: No hay señales pendientes de promociones.");
        return;
      }

      logger.info(`⏰ checkPromotionSends: ${signalRows.length} lote(s) de promoción(es) detectado(s).`);

      // ── 2) Procesar cada lote ────────────────────────────────
      for (const signal of signalRows) {
        const { promotion_id, sent_at } = signal;

        logger.info(`📤 Procesando lote: promotion_id=${promotion_id}, sent_at=${sent_at}`);

        // ── 2a) Obtener datos de la promoción ────────────────
        const [promoRows] = await db.execute(
          `SELECT p.id, p.title, p.description, p.price, p.presale_price,
                  p.conditions, p.public_url, p.start_date, p.end_date, p.image,
                  p.target_segment, b.name AS business_name
           FROM promotions p
           LEFT JOIN businesses b ON p.business_id = b.id
           WHERE p.id = ? AND p.type = 'promocion' AND p.status = 'active'`,
          [promotion_id]
        );

        if (!promoRows.length) {
          logger.warn(`⚠️ Promoción #${promotion_id} no encontrada o no activa. Eliminando señales huérfanas.`);
          await db.execute(
            `DELETE FROM promotion_sends WHERE promotion_id = ? AND sent_at = ? AND confirmado IS NULL`,
            [promotion_id, sent_at]
          );
          continue;
        }

        const promo = promoRows[0];

        // ── 2b) Construir mensaje ────────────────────────────
        let message = `🎉 *Te informamos sobre nuestra increíble promoción:*\n\n`;
        message += `━━━━━━━━━━━━━━━━━━━━━\n`;
        message += `🎊 *${promo.title}*\n`;
        if (promo.business_name) message += `📍 *${promo.business_name}*\n`;
        message += `━━━━━━━━━━━━━━━━━━━━━\n\n`;

        if (promo.description) {
          const desc = promo.description.length > 500
            ? promo.description.substring(0, 500) + "…"
            : promo.description;
          message += `${desc}\n\n`;
        }

        if (promo.price) message += `💰 *Precio:* $${parseFloat(promo.price).toFixed(2)}\n`;
        if (promo.presale_price) message += `🏷️ *Precio preventa:* $${parseFloat(promo.presale_price).toFixed(2)}\n`;

        if (promo.conditions) message += `\n📋 *Condiciones:* ${promo.conditions}\n`;

        if (promo.start_date) {
          const start = new Date(promo.start_date).toLocaleDateString("es-MX");
          message += `📅 *Inicio:* ${start}\n`;
        }
        if (promo.end_date) {
          const end = new Date(promo.end_date).toLocaleDateString("es-MX");
          message += `📅 *Fin:* ${end}\n`;
        }

        if (promo.public_url) {
          message += `\n🔗 *Más información:* ${promo.public_url}`;
        }

        // ── 2c) Obtener los wa_id de las filas señal de este lote ──
        const [signalRowsWithWa] = await db.execute(
          `SELECT id, wa_id FROM promotion_sends
           WHERE promotion_id = ? AND sent_at = ? AND confirmado IS NULL AND sent_via = 'whatsapp'
           ORDER BY id ASC`,
          [promotion_id, sent_at]
        );

        if (!signalRowsWithWa.length) {
          logger.warn(`⚠️ No hay filas señal con wa_id para promoción #${promotion_id}.`);
          continue;
        }

        let sentCount = 0;
        const errors = [];

        for (const signalRow of signalRowsWithWa) {
          const { id: signalId, wa_id: waId } = signalRow;

          if (!waId) {
            logger.warn(`⚠️ Fila señal #${signalId} sin wa_id. Se omite.`);
            continue;
          }

          try {
            // Enviar imagen si existe
            if (promo.image) {
              const imageUrl = `${IMAGES_BASE_URL}/${promo.image}`;
              try {
                await sendWA(wa.phoneNumberId, wa.token, waId, {
                  type: "image",
                  image: { link: imageUrl },
                });
                await new Promise((r) => setTimeout(r, 1000));
              } catch (imgErr) {
                logger.warn(`⚠️ No se pudo enviar imagen a ${waId}:`, imgErr?.response?.data || imgErr);
              }
            }

            // Enviar mensaje de texto
            await sendText(wa, waId, message);

            // Marcar la fila como confirmada (enviada)
            await db.execute(
              `UPDATE promotion_sends
               SET confirmado = NOW()
               WHERE id = ?`,
              [signalId]
            );

            sentCount++;

            // Pausa para evitar rate limiting
            await new Promise((r) => setTimeout(r, 500));
          } catch (err) {
            logger.error(`❌ Error al enviar a ${waId}:`, err?.response?.data || err);
            errors.push({ waId, error: err?.response?.data?.error?.message || err.message });
          }
        }

        logger.info(`✅ Promoción #${promotion_id} enviada a ${sentCount}/${signalRowsWithWa.length} usuarios`);
      }

    } catch (err) {
      logger.error("❌ Error en checkPromotionSends:", err?.response?.data || err);
    }
  }
);

// =========================================================
// ⏰ REVISAR EVENTS_SENDS (Cada 5 minutos)
// =========================================================
// Función programada que se ejecuta cada 5 minutos.
// Detecta nuevas filas en events_sends donde confirmado IS NULL
// (señales insertadas por el sitio web) y las procesa:
//   1. Obtiene los datos del evento (incluye business_name)
//   2. Construye el mensaje con el nombre del negocio
//   3. Obtiene los destinatarios (wa_id) directamente de las filas señal
//   4. Envía el mensaje de WhatsApp con la información del evento
//   5. Marca las filas como confirmadas (confirmado = NOW())

export const checkEventSends = onSchedule(
  {
    schedule: "every 5 minutes",
    region: "us-central1",
    secrets: [
      WHATSAPP_TOKEN,
      WHATSAPP_PHONE_NUMBER_ID,
      DB_HOST,
      DB_USER,
      DB_PASSWORD,
      DB_NAME,
    ],
    timeoutSeconds: 540, // 9 minutos máximo (más que el intervalo de 5 min)
  },
  async (event) => {
    const cfg = {
      WHATSAPP_TOKEN: WHATSAPP_TOKEN.value(),
      WHATSAPP_PHONE_NUMBER_ID: WHATSAPP_PHONE_NUMBER_ID.value(),
      DB_HOST: DB_HOST.value(),
      DB_USER: DB_USER.value(),
      DB_PASSWORD: DB_PASSWORD.value(),
      DB_NAME: DB_NAME.value(),
    };

    const db = getPool(cfg);
    const wa = {
      token: cfg.WHATSAPP_TOKEN,
      phoneNumberId: cfg.WHATSAPP_PHONE_NUMBER_ID,
    };

    try {
      // ── 1) Detectar lotes señal (confirmado IS NULL) ─────────
      const [signalRows] = await db.execute(
        `SELECT event_id, sent_at, COUNT(*) AS filas
         FROM events_sends
         WHERE confirmado IS NULL AND sent_via = 'whatsapp'
         GROUP BY event_id, sent_at
         ORDER BY sent_at ASC`
      );

      if (!signalRows.length) {
        logger.info("⏰ checkEventSends: No hay señales pendientes de eventos.");
        return;
      }

      logger.info(`⏰ checkEventSends: ${signalRows.length} lote(s) de evento(s) detectado(s).`);

      // ── 2) Procesar cada lote ────────────────────────────────
      for (const signal of signalRows) {
        const { event_id, sent_at } = signal;

        logger.info(`📤 Procesando lote: event_id=${event_id}, sent_at=${sent_at}`);

        // ── 2a) Obtener datos del evento ───────────────────────
        const [eventRows] = await db.execute(
          `SELECT e.id, e.name, e.description, e.price, e.date, e.whatsapp,
                  e.image, b.name AS business_name, b.whatsapp AS business_whatsapp
           FROM events e
           LEFT JOIN businesses b ON e.business_id = b.id
           WHERE e.id = ? AND e.status = 'active' AND e.bot_authorized = 1`,
          [event_id]
        );

        if (!eventRows.length) {
          logger.warn(`⚠️ Evento #${event_id} no encontrado o no activo. Eliminando señales huérfanas.`);
          await db.execute(
            `DELETE FROM events_sends WHERE event_id = ? AND sent_at = ? AND confirmado IS NULL`,
            [event_id, sent_at]
          );
          continue;
        }

        const evt = eventRows[0];

        // ── 2b) Construir mensaje ────────────────────────────
        let message = `📅 *¡Te invitamos a nuestro evento!*\n\n`;
        message += `━━━━━━━━━━━━━━━━━━━━━\n`;
        message += `📌 *${evt.name}*\n`;
        if (evt.business_name) message += `📍 *${evt.business_name}*\n`;
        message += `━━━━━━━━━━━━━━━━━━━━━\n\n`;

        if (evt.description) {
          const desc = evt.description.length > 500
            ? evt.description.substring(0, 500) + "…"
            : evt.description;
          message += `${desc}\n\n`;
        }

        if (evt.date) {
          const dateObj = new Date(evt.date);
          const dateStr = dateObj.toLocaleDateString("es-MX", {
            weekday: "long",
            day: "numeric",
            month: "long",
            year: "numeric",
          });
          const timeStr = dateObj.toLocaleTimeString("es-MX", {
            hour: "2-digit",
            minute: "2-digit",
          });
          message += `📅 *Fecha:* ${dateStr}\n`;
          message += `⏰ *Hora:* ${timeStr}\n`;
        }

        if (evt.price) message += `💰 *Precio:* $${parseFloat(evt.price).toFixed(2)}\n`;

        const whatsappNumber = evt.whatsapp || evt.business_whatsapp;
        if (whatsappNumber) {
          message += `\n📞 *Más información:* ${whatsappNumber}`;
        }

        // ── 2c) Obtener los wa_id de las filas señal de este lote ──
        const [signalRowsWithWa] = await db.execute(
          `SELECT id, wa_id FROM events_sends
           WHERE event_id = ? AND sent_at = ? AND confirmado IS NULL AND sent_via = 'whatsapp'
           ORDER BY id ASC`,
          [event_id, sent_at]
        );

        if (!signalRowsWithWa.length) {
          logger.warn(`⚠️ No hay filas señal con wa_id para evento #${event_id}.`);
          continue;
        }

        let sentCount = 0;
        const errors = [];

        for (const signalRow of signalRowsWithWa) {
          const { id: signalId, wa_id: waId } = signalRow;

          if (!waId) {
            logger.warn(`⚠️ Fila señal #${signalId} sin wa_id. Se omite.`);
            continue;
          }

          try {
            // Enviar imagen si existe
            if (evt.image) {
              const imageUrl = `${IMAGES_BASE_URL}/${evt.image}`;
              try {
                await sendWA(wa.phoneNumberId, wa.token, waId, {
                  type: "image",
                  image: { link: imageUrl },
                });
                await new Promise((r) => setTimeout(r, 1000));
              } catch (imgErr) {
                logger.warn(`⚠️ No se pudo enviar imagen a ${waId}:`, imgErr?.response?.data || imgErr);
              }
            }

            // Enviar mensaje de texto
            await sendText(wa, waId, message);

            // Marcar la fila como confirmada (enviada)
            await db.execute(
              `UPDATE events_sends
               SET confirmado = NOW()
               WHERE id = ?`,
              [signalId]
            );

            sentCount++;

            // Pausa para evitar rate limiting
            await new Promise((r) => setTimeout(r, 500));
          } catch (err) {
            logger.error(`❌ Error al enviar a ${waId}:`, err?.response?.data || err);
            errors.push({ waId, error: err?.response?.data?.error?.message || err.message });
          }
        }

        logger.info(`✅ Evento #${event_id} enviado a ${sentCount}/${signalRowsWithWa.length} usuarios`);
      }

    } catch (err) {
      logger.error("❌ Error en checkEventSends:", err?.response?.data || err);
    }
  }
);
// =========================================================
// ⏰ REVISAR MENSAJES_ENVIOS PENDIENTES (Cada 5 minutos)
// =========================================================
// Función programada que se ejecuta cada 5 minutos.
// Busca filas en mensajes_envios con estado = 'pendiente' y las procesa:
//   1. Consulta el último mensaje entrante del usuario (chatbot_sessions.updated_at)
//   2. Si hay menos de 24 h desde ese mensaje → tipo_envio = 'libre' (texto libre)
//   3. Si pasaron más de 24 h o el usuario nunca escribió → tipo_envio = 'template'
//      (plantilla marketing_colonbot_texto con el mensaje como parámetro)
//   4. Envía el mensaje por WhatsApp y guarda el wamid en meta_message_id
//   5. Marca la fila como 'enviado' o 'error' (sin reintentar)
// Nota: la columna de calendarización es 'progamado_en' (nombre real en la BD).

// =========================================================
// 🔑 DETECTAR ESQUEMA DE mensajes_envios
// =========================================================
// La tabla mensajes_envios NO usa una columna 'id' (usa 'id_envio',
// entre otras). Para poder consultar y actualizar cada fila de forma
// segura se detecta en ejecución: la llave (PRIMARY KEY), la lista de
// columnas y la columna de orden de cola.

/**
 * Sanitiza un texto para usarlo como parámetro de una plantilla de
 * WhatsApp. La API rechaza parámetros de texto que contengan saltos de
 * línea, tabulaciones o más de 4 espacios consecutivos (error #132018).
 */
function sanitizeTemplateParam(text) {
  if (!text) return "";
  return String(text)
    .replace(/\r\n/g, " ")
    .replace(/[\r\n\t]/g, " ")
    .replace(/ {4,}/g, " ")
    .trim();
}

async function detectMensajesEnviosMeta(db) {
  let keyCol = null;

  try {
    const [keys] = await db.execute(
      "SHOW KEYS FROM mensajes_envios WHERE Key_name = 'PRIMARY'"
    );
    keyCol = keys?.[0]?.Column_name || null;
  } catch (e) {
    logger.warn("⚠️ SHOW KEYS falló para mensajes_envios:", e);
  }

  let columns = [];
  try {
    const [cols] = await db.execute("SHOW COLUMNS FROM mensajes_envios");
    columns = cols.map((c) => c.Field);
  } catch (e) {
    logger.warn("⚠️ SHOW COLUMNS falló para mensajes_envios:", e);
  }

  if (!keyCol) keyCol = columns[0] || null;

  // Columna de orden preferida según está presente en la tabla
  const preferOrder = ["programado_en", "progamado_en", "procesado_en", "actualizado_en"];
  const orderCol = preferOrder.find((c) => columns.includes(c)) || keyCol;

  return { keyCol, columns, orderCol };
}

export const checkMessageSendsColonBot = onSchedule(
  {
    schedule: "every 5 minutes",
    timeZone: "America/Mexico_City",
    region: "us-central1",
    secrets: [
      WHATSAPP_TOKEN,
      WHATSAPP_PHONE_NUMBER_ID,
      DB_HOST,
      DB_USER,
      DB_PASSWORD,
      DB_NAME,
    ],
    timeoutSeconds: 540, // 9 minutos máximo (más que el intervalo de 5 min)
  },
  async (event) => {
    const cfg = {
      WHATSAPP_TOKEN: WHATSAPP_TOKEN.value(),
      WHATSAPP_PHONE_NUMBER_ID: WHATSAPP_PHONE_NUMBER_ID.value(),
      DB_HOST: DB_HOST.value(),
      DB_USER: DB_USER.value(),
      DB_PASSWORD: DB_PASSWORD.value(),
      DB_NAME: DB_NAME.value(),
    };

    const db = getPool(cfg);
    const wa = {
      token: cfg.WHATSAPP_TOKEN,
      phoneNumberId: cfg.WHATSAPP_PHONE_NUMBER_ID,
    };

    try {
      // ── 0) Detectar esquema real de mensajes_envios ──
      const meta = await detectMensajesEnviosMeta(db);
      if (!meta.keyCol) {
        logger.error("❌ checkMessageSendsColonBot: no se pudo detectar la llave de mensajes_envios.");
        return;
      }
      logger.info(`⏰ checkMessageSendsColonBot: llave=${meta.keyCol} orden=${meta.orderCol}`);

      // ── 1) Consultar cola de mensajes pendientes ────────
      const [pending] = await db.execute(
        `SELECT \`${meta.keyCol}\` AS id_mensaje_envio, whatsapp, mensaje,
                ultimo_mensaje_usuario_en
         FROM mensajes_envios
         WHERE estado = 'pendiente'
         ORDER BY \`${meta.orderCol}\` ASC`
      );

      if (!pending.length) {
        logger.info("⏰ checkMessageSendsColonBot: No hay mensajes pendientes.");
        return;
      }

      logger.info(`⏰ checkMessageSendsColonBot: ${pending.length} mensaje(s) pendiente(s).`);

      // ── 2) Procesar cada mensaje individualmente ────────
      for (const msg of pending) {
        const keyVal = msg.id_mensaje_envio;
        const whatsapp = msg.whatsapp;
        const mensaje = msg.mensaje;
        const ultimoMensajeUsuario = msg.ultimo_mensaje_usuario_en;

        try {
          // ── 2a) Fecha del último mensaje entrante del usuario ──
          // Se usa la columna ultimo_mensaje_usuario_en de la propia fila.

          // ── 2b) ¿Menos de 24 horas? → 'libre', si no → 'template' ──
          let tipoEnvio = "template";
          if (ultimoMensajeUsuario) {
            const diffMs = Date.now() - new Date(ultimoMensajeUsuario).getTime();
            if (diffMs >= 0 && diffMs < 24 * 60 * 60 * 1000) {
              tipoEnvio = "libre";
            }
          }

          // ── 2c) Guardar el tipo de envío ────────────────
          await db.execute(
            `UPDATE mensajes_envios
             SET tipo_envio = ?, actualizado_en = NOW()
             WHERE \`${meta.keyCol}\` = ?`,
            [tipoEnvio, keyVal]
          );

          // ── 2d) Construir payload según tipo ────────────
          let payload;
          if (tipoEnvio === "libre") {
            payload = { type: "text", text: { body: mensaje } };
          } else {
            payload = {
              type: "template",
              template: {
                name: "marketing_colonbot_texto",
                language: { code: "es_MX" },
                components: [
                  {
                    type: "body",
                    parameters: [
                      { type: "text", text: sanitizeTemplateParam(mensaje) },
                    ],
                  },
                ],
              },
            };
          }

          // ── 2e) Enviar por WhatsApp ─────────────────────
          const result = await sendWA(wa.phoneNumberId, wa.token, whatsapp, payload);
          const wamid = result?.data?.messages?.[0]?.id;

          // ── 2f) Guardar wamid y marcar 'enviado' ────────
          await db.execute(
            `UPDATE mensajes_envios
             SET meta_message_id = ?, estado = 'enviado',
                 procesado_en = NOW(), actualizado_en = NOW()
             WHERE \`${meta.keyCol}\` = ?`,
            [wamid, keyVal]
          );

          logger.info(`✅ checkMessageSendsColonBot: enviado (${tipoEnvio}) key=${keyVal} wamid=${wamid}`);

          // Pausa para evitar rate limiting
          await new Promise((r) => setTimeout(r, 500));
        } catch (err) {
          const detail =
            err?.response?.data?.error?.message || err?.message || "Error de envío";
          logger.error(`❌ Error al enviar mensaje key=${keyVal}:`, err?.response?.data || err);

          // ── 2g) Marcar 'error' (no se reintenta) ────────
          try {
            await db.execute(
              `UPDATE mensajes_envios
               SET estado = 'error', detalle_error = ?,
                   procesado_en = NOW(), actualizado_en = NOW()
               WHERE \`${meta.keyCol}\` = ?`,
              [detail, keyVal]
            );
          } catch (dbErr) {
            logger.error(`❌ No se pudo marcar error en mensajes_envios key=${keyVal}:`, dbErr);
          }
        }
      }
    } catch (err) {
      logger.error("❌ Error en checkMessageSendsColonBot:", err?.response?.data || err);
    }
  }
);
//Fin del archivo functions/index.js