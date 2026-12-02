// actualizar.js — EP3 BDY0101 Forma A (ContentFlow)
// Construye las 3 colecciones analíticas en la base "contentflow_analitica".
//
// Nota sobre $out: el cluster gratuito (M0) de Atlas corta la conexión cuando
// $out escribe en OTRA base de datos ({ $out: { db, coll } }); probado el
// 2026-12-02: $out a la misma base funciona, $merge a otra base funciona, $out
// a otra base cierra la conexión (MongoNetworkError). Por eso cada pipeline
// termina en $merge y, ANTES de ejecutarlo, se elimina la colección de destino.
// El efecto es el mismo que $out: la colección se reemplaza completa en cada
// ejecución, así que el script se puede volver a ejecutar sin duplicar datos
// (requisito IE8).
//
// Uso (desde la carpeta que contiene "datos/" y este script dentro de datos/):
//   docker run --rm -it -v "${PWD}/datos:/datos" mongo:8.0 `
//     mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/actualizar.js
//
// Requisito previo: NiFi ya llenó contentflow.reacciones_limpias (T1).

db = db.getSiblingDB("contentflow");
const DESTINO = "contentflow_analitica";
const analitica = db.getSiblingDB(DESTINO);

// Reemplaza la colección destino completa (equivalente a $out en otra base).
function reemplazar(nombre, pipeline) {
  analitica.getCollection(nombre).drop();
  db.getCollection(pipeline.origen).aggregate(pipeline.etapas.concat([
    { $merge: { into: { db: DESTINO, coll: nombre }, whenMatched: "replace", whenNotMatched: "insert" } }
  ]));
}

// Limpieza de colecciones de prueba del diagnóstico (no hace nada si no existen).
db.prueba_out.drop();
analitica.prueba_merge.drop();
analitica.prueba.drop();

// Índices de apoyo para los $lookup (createIndex no hace nada si ya existe).
db.reacciones_limpias.createIndex({ publicacion_id: 1 });
db.reacciones_limpias.createIndex({ usuario_id: 1 });
db.comentarios.createIndex({ publicacion_id: 1 });
db.comentarios.createIndex({ usuario_id: 1 });
db.publicaciones.createIndex({ usuario_id: 1 });

// T2: un comentario "con texto" es el que, sin espacios, no queda vacío.
const comentarioConTexto = {
  $gt: [{ $strLenCP: { $trim: { input: { $ifNull: ["$comentario", ""] } } } }, 0]
};

// ---------------------------------------------------------------------------
// 1) interacciones_publicacion — un documento por publicación (600)
// ---------------------------------------------------------------------------
reemplazar("interacciones_publicacion", { origen: "publicaciones", etapas: [
  // T4: fecha de texto -> tipo fecha
  { $addFields: { fecha_publicacion: { $toDate: "$fecha_publicacion" } } },
  // T5: cruce con reacciones_limpias (sin duplicados, viene de NiFi)
  { $lookup: {
      from: "reacciones_limpias",
      localField: "_id",
      foreignField: "publicacion_id",
      as: "r"
  } },
  // T5 + T2: cruce con comentarios, solo los que tienen texto
  { $lookup: {
      from: "comentarios",
      localField: "_id",
      foreignField: "publicacion_id",
      pipeline: [ { $match: { $expr: comentarioConTexto } } ],
      as: "c"
  } },
  // T6: cálculo de interacciones
  { $project: {
      _id: 1,
      categoria: 1,
      tipo: 1,
      fecha_publicacion: 1,
      hora: { $hour: "$fecha_publicacion" },
      reacciones: { $size: "$r" },
      comentarios: { $size: "$c" }
  } },
  { $addFields: { interacciones: { $add: ["$reacciones", "$comentarios"] } } },
] });

// ---------------------------------------------------------------------------
// 2) actividad_usuario — un documento por usuario (300)
// ---------------------------------------------------------------------------
reemplazar("actividad_usuario", { origen: "usuarios", etapas: [
  { $lookup: { from: "publicaciones", localField: "_id", foreignField: "usuario_id",
               pipeline: [ { $project: { _id: 1 } } ], as: "p" } },
  { $lookup: { from: "reacciones_limpias", localField: "_id", foreignField: "usuario_id",
               pipeline: [ { $project: { _id: 1 } } ], as: "r" } },
  { $lookup: { from: "comentarios", localField: "_id", foreignField: "usuario_id",
               pipeline: [ { $match: { $expr: comentarioConTexto } }, { $project: { _id: 1 } } ],
               as: "c" } },
  { $project: {
      _id: 1,
      nombre: 1,
      // T3: quitar espacios, todo en minúscula y luego la primera letra en mayúscula
      pais: {
        $let: {
          vars: { p: { $toLower: { $trim: { input: "$pais" } } } },
          in: { $concat: [
            { $toUpper: { $substrCP: ["$$p", 0, 1] } },
            { $substrCP: ["$$p", 1, { $subtract: [{ $strLenCP: "$$p" }, 1] }] }
          ] }
        }
      },
      dispositivo: 1,
      // T6: interacciones = publicaciones + reacciones + comentarios
      interacciones: { $add: [ { $size: "$p" }, { $size: "$r" }, { $size: "$c" } ] }
  } },
  // T6: segmento
  { $addFields: {
      segmento: { $switch: {
        branches: [
          { case: { $gte: ["$interacciones", 40] }, then: "Alto" },
          { case: { $gte: ["$interacciones", 10] }, then: "Medio" },
          { case: { $gte: ["$interacciones", 1] },  then: "Bajo" }
        ],
        default: "Inactivo"
      } }
  } },
] });

// ---------------------------------------------------------------------------
// 3) cumplimiento_campanas — un documento por campaña (12)
// ---------------------------------------------------------------------------
reemplazar("cumplimiento_campanas", { origen: "campanas", etapas: [
  // T5: reacciones y comentarios de las publicaciones asociadas (array)
  { $lookup: { from: "reacciones_limpias", localField: "publicaciones_asociadas",
               foreignField: "publicacion_id", pipeline: [ { $project: { _id: 1 } } ], as: "r" } },
  { $lookup: { from: "comentarios", localField: "publicaciones_asociadas",
               foreignField: "publicacion_id",
               pipeline: [ { $match: { $expr: comentarioConTexto } }, { $project: { _id: 1 } } ],
               as: "c" } },
  { $project: {
      _id: 1,
      nombre: 1,
      reacciones_logradas: { $size: "$r" },
      comentarios_logrados: { $size: "$c" },
      meta_reacciones: "$metricas_objetivo.reacciones",
      meta_comentarios: "$metricas_objetivo.comentarios"
  } },
  // T6: % de cumplimiento con 1 decimal
  { $addFields: {
      cumplimiento_reacciones:  { $round: [ { $multiply: [ { $divide: ["$reacciones_logradas",  "$meta_reacciones"] },  100 ] }, 1 ] },
      cumplimiento_comentarios: { $round: [ { $multiply: [ { $divide: ["$comentarios_logrados", "$meta_comentarios"] }, 100 ] }, 1 ] }
  } },
  // T6: estado
  { $addFields: {
      estado: { $switch: {
        branches: [
          { case: { $and: [ { $gte: ["$cumplimiento_reacciones", 100] }, { $gte: ["$cumplimiento_comentarios", 100] } ] }, then: "Cumplida" },
          { case: { $or:  [ { $gte: ["$cumplimiento_reacciones", 100] }, { $gte: ["$cumplimiento_comentarios", 100] } ] }, then: "Parcial" }
        ],
        default: "No cumplida"
      } }
  } },
] });

// Resumen para la evidencia
const a = analitica;
print("reacciones (origen):          " + db.reacciones.countDocuments());
print("reacciones_limpias:           " + db.reacciones_limpias.countDocuments());
print("interacciones_publicacion:    " + a.interacciones_publicacion.countDocuments());
print("actividad_usuario:            " + a.actividad_usuario.countDocuments());
print("cumplimiento_campanas:        " + a.cumplimiento_campanas.countDocuments());
print("países distintos:             " + a.actividad_usuario.distinct("pais").join(", "));
