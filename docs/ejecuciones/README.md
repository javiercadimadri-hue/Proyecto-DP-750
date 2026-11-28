# Registro de ejecuciones en Databricks

Regla del proyecto: todo lo que se ejecuta en el workspace sale antes de un
fichero de este repositorio (notebook, SQL o definición de job). El repo es la
fuente de verdad; lo que solo existe en el workspace no cuenta.

Cada ejecución se anota en `registro.md` con fecha (UTC), qué fichero del repo
se ejecutó, con qué parámetros y el resultado (recuentos y salidas).
