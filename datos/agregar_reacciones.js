// agregar_reacciones.js — evidencia de automatización (Apartado 2)
// Inserta 20 reacciones NUEVAS en contentflow.reacciones (datos de prueba).
// Las hacen 20 usuarios que hoy están "Inactivo", sobre publicaciones de la
// campaña "Innovación Abierta", para que el cambio se note en el dashboard.
// No es idempotente a propósito: ejecútalo UNA sola vez.
//
// Uso:
//   docker run --rm -it -v "${PWD}/datos:/datos" mongo:8.0 `
//     mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/agregar_reacciones.js

db = db.getSiblingDB("contentflow");
const analitica = db.getSiblingDB("contentflow_analitica");

const inactivos = analitica.actividad_usuario
  .find({ segmento: "Inactivo" }, { _id: 1 }).sort({ _id: 1 }).limit(20).toArray()
  .map(u => u._id);
const pubs = db.campanas.findOne({ nombre: "Innovación Abierta" }).publicaciones_asociadas;

const nuevas = inactivos.map((usuario, i) => ({
  _id: `react_nueva_${i + 1}`,
  usuario_id: usuario,
  publicacion_id: pubs[i % pubs.length],
  tipo_reaccion: "Me gusta",
  fecha: `2025-06-30T${String(10 + (i % 10)).padStart(2, "0")}:00:00`
}));

db.reacciones.insertMany(nuevas);
print(`Insertadas: ${nuevas.length}. Total en reacciones: ${db.reacciones.countDocuments()}`);
