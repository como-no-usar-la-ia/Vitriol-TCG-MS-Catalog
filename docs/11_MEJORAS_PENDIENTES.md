# Mejoras Pendientes - Catalog Service

## Fecha: 2026-01-28

---

## 1. Búsqueda Multilingual (Prioridad: Media)

**Problema identificado:**
Los datos importados de Scryfall están principalmente en inglés. Las búsquedas en otros idiomas (ej: "paige la intocable") no devuelven resultados.

**Solución propuesta:**
1. Scryfall proporciona `printed_names` en múltiples idiomas
2. Agregar nombres localizados al campo `attributes` o como tablas auxiliares
3. Implementar búsqueda que incluya nombres en todos los idiomas soportados

**Campos disponibles en Scryfall:**
- `card_faces[].printed_name` - Nombre impreso en la carta
- `printed_name` - Nombre en el idioma de la printing
- `lang` - Idioma de la carta (`en`, `es`, `fr`, `de`, `it`, `pt`, `ja`, `ko`, `ru`, `zhs`, `zht`)

**Implementación:**
```python
# En scryfall.py - normalize_card()
if raw_card.get("card_faces"):
    for face in raw_card["card_faces"]:
        if face.get("printed_name"):
            # Agregar a attributes["localized_names"]
            attributes["localized_names"].append({
                "lang": raw_card.get("lang", "en"),
                "name": face["printed_name"]
            })
```

**Ejemplo de uso:**
```bash
catalog-service search "phage the untouchable"  # ✓ funciona
catalog-service search "paige la intocable"     # ✗ no funciona (pendiente)
```

---

## 2. Campo `cmc` NUMERIC(10, 2) (Prioridad: Alta - COMPLETADO ✅)

**Problema:** La carta "Gleemax" tiene CMC 1,000,000, que excedía NUMERIC(5, 2).

**Solución aplicada:**
- Cambiado a `NUMERIC(10, 2)` en modelo y BD
- Documentación actualizada

---

## 3. External IDs con oracle_id duplicado (Prioridad: Alta - COMPLETADO ✅)

**Problema:** `scryfall_oracle` y `scryfall_face_X` causaban violaciones de restricción única porque el mismo oracle_id pertenece a múltiples impresiones.

**Solución aplicada:**
- Eliminado `scryfall_oracle` como external_id
- Eliminado `scryfall_face_X` como external_ids
- `oracle_id` ahora se almacena en `attributes["oracle_id"]`
- Solo se usa `scryfall` ID como external_id único

---

## 4. Próximas mejoras sugeridas

### 4.1. Búsqueda avanzada con filtros
- Filtro por set_code
- Filtro por colores (WUBRGC)
- Filtro por rarity
- Filtro por tipo (creature, sorcery, etc.)

### 4.2. Paginación en resultados de búsqueda
- Actualmente devuelve todos los resultados
- Implementar `--limit` y `--offset` en CLI

### 4.3. Estadísticas del catálogo
- Conteo de cartas por set
- Conteo de cartas por color
- Conteo de cartas por tipo

### 4.4. Actualización incremental del catálogo
- Detectar cambios en Scryfall (bulk data se actualiza diariamente)
- Solo importar cartas nuevas/actualizadas

---

## 5. Campos adicionales de Scryfall no importados

Scryfall proporciona más datos que podrían ser útiles:

- `legalities` - Formatos donde la carta es legal
- `prices` - Precios en USD, EUR, TIX
- `related_uris` - Enlaces a tcgplayer, edhrec, etc.
- `purchase_uris` - Enlaces de compra
- `keywords` - Palabras clave de la carta

---

## Notas de migración

Si se implementa búsqueda multilingual:

1. **Requiere:** Re-importar catálogo con el código actualizado
2. **Tiempo estimado:** ~10 minutos adicionales
3. **Impacto:** Ligero aumento en tamaño de BD (~5-10%)
