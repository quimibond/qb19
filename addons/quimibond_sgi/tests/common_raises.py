# -*- coding: utf-8 -*-
"""``assertRaisesRegex`` que deshace lo que alcanzó a escribir el error.

El ``assertRaises`` de Odoo abre un savepoint y lo regresa si el error sale;
el ``assertRaisesRegex`` de unittest no. Un candado que se revisa después del
write (la NC que ya quedó cerrada, el renglón que ya se agregó) dejaba el
cambio y la prueba seguía sobre datos que no existirían en producción."""
from contextlib import contextmanager


class SgiRollbackRaisesMixin:

    @contextmanager
    def _sgi_raises_regex(self, exception, regex):
        with super().assertRaisesRegex(exception, regex) as cm, self.env.cr.savepoint():
            yield cm

    def assertRaisesRegex(self, exception, regex, *args, **kwargs):
        if args or kwargs:
            return super().assertRaisesRegex(exception, regex, *args, **kwargs)
        return self._sgi_raises_regex(exception, regex)
