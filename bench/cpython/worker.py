import os
import time

from synthetic_site import application as site_app


def application():
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    app=site_app()
    serving=app.wsgi_app
    def timed(environ,start_response):
        started=time.process_time_ns()
        def headers(status,values,exc_info=None):
            values.append(('Server-Timing',f'worker;dur={(time.process_time_ns()-started)/1e6:.6f}'))
            return start_response(status,values,exc_info)
        return serving(environ,headers)
    app.wsgi_app=timed
    return app
