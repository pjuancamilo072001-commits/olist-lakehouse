# Despliegue dev → prd

## Qué cambia entre entornos

| | dev | prd |
|---|---|---|
| Target del bundle | `dev` (`mode: development`) | `prd` (`mode: production`) |
| Catálogo | `olist_dev` | `olist_prd` |
| Workspace | `host` de dev | `host` de prd |
| Identidad de ejecución | tu usuario | service principal (`run_as`) |
| Ruta de despliegue | carpeta del usuario | `/Workspace/Shared/bundles/...` |
| Bloque de `config.yml` | `dev` | `prd` |

El código de `src/` y `governance/` es idéntico en ambos entornos. Lo que cambia son las
variables del bundle y el bloque de `config.yml`, que el CI obliga a tener las mismas claves.

## Pasos

```bash
# 1. Validar
databricks bundle validate -t prd --var prd_service_principal=<application-id>

# 2. Desplegar: crea esquemas, pipeline y job en el workspace de prd
databricks bundle deploy -t prd --var prd_service_principal=<application-id>

# 3. Primera ejecución: funciones → pipeline → tags y permisos
databricks bundle run lakehouse_workflow -t prd --var prd_service_principal=<application-id>
```

El service principal necesita:
- `USE CATALOG` y `CREATE SCHEMA` en `olist_prd`;
- escritura en el Volume `olist_prd.bronze.landing` (o lectura sobre la external location si usas S3/ADLS);
- permiso para crear funciones y aplicar tags en `olist_prd.gold`.

## Checklist de promoción

- [ ] `bundle validate -t prd` sin errores
- [ ] Pipeline `olist_lakehouse_prd` termina en verde
- [ ] `sql/validaciones.sql` en `olist_prd`: grano, reconciliación y reparto de pagos OK
- [ ] `information_schema.column_masks` muestra las máscaras en `olist_prd.gold`
- [ ] Consulta a `dim_customers_secure` como analista: enmascarada y filtrada
- [ ] Dashboard apuntando a `olist_prd`

## Evidencia

<!-- Capturas: salida de bundle deploy, pipeline en verde en prd, validaciones en prd -->
