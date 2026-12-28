import ast, types, time, threading, logging
from pathlib import Path
class Response:
    def __init__(self, body, status=200):
        self.body=body; self.status_code=status; self.ok=status<400; self.text=str(body)
    def json(self): return self.body
class MockHTTP:
    def __init__(self, position=0, position_status=200, submit_status=200):
        self.calls=[]; self.sessions=[]; self.position=position; self.position_status=position_status; self.submit_status=submit_status
    class RequestException(Exception): pass
    def Session(self):
        parent=self
        class Session:
            closed=False
            def __enter__(self): return self
            def __exit__(self,*args): self.closed=True
            def get(self,*args,**kwargs): return parent.get(*args,**kwargs,owner=self)
            def post(self,*args,**kwargs): return parent.post(*args,**kwargs,owner=self)
        s=Session();self.sessions.append(s);return s
    def get(self,url,**kw):
        self.calls.append(("GET",url,kw))
        return Response({"Positions":[{"Symbol":"SOXL","Quantity":str(self.position)}]},self.position_status)
    def post(self,url,**kw):
        self.calls.append(("POST",url,kw))
        return Response({"Orders":[{"OrderID":"MOCK-ONLY"}]},self.submit_status)
def env(path, http, action="BUY", size=50, **overrides):
    tree=ast.parse(Path(path).read_text())
    names={"webhook","parse_share_quantity","get_soxl_live_position","build_live_market_order","submit_live_market_order","log_webhook_response_time"}
    nodes=[node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name in names]
    for node in nodes: node.decorator_list=[]
    setup=dict(time=time, g=types.SimpleNamespace(), requests=http, log=logging.getLogger("mock"),
      request=types.SimpleNamespace(is_json=True,get_json=lambda **kw:{"strategy":"SOXL_REGULAR","symbol":"SOXL","action":action,"size":size}),
      jsonify=lambda obj:obj, last_webhook={}, journal_tv_signal=lambda *a:None,
      WEBHOOK_TOKEN="MOCK", ALLOWED_SYMBOL="SOXL", ALLOWED_STRATEGIES={"SOXL_REGULAR","SOXL_OVERNIGHT"},
      MAX_REGULAR_SHARE_QTY=50,MAX_LIVE_SHARE_QTY=20,TRADING_ENABLED="YES",LIVE_TRADING_ENABLED="YES",
      live_strategy_mode_selected=lambda strategy:True,live_order_capability_ready=lambda:True,
      live_market_session_now=lambda:True,duplicate_signal=lambda *args:False,
      get_valid_access_token=lambda:("MOCK-ACCESS",None), live_order_lock=threading.Lock(),
      TS_LIVE_ACCOUNT_ID="MOCK-ACCOUNT", TS_LIVE_API_BASE_URL="https://mock.invalid/v3",
      ts_headers=lambda token:{"Authorization":"MOCK"},order_capability_ready=lambda:True)
    setup.update(overrides)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),"exec"),setup)
    return setup
import sys
old=sys.argv[1] if len(sys.argv)>1 else None
new=sys.argv[2] if len(sys.argv)>2 else str(Path(__file__).resolve().parents[1] / "app.py")
cases=[
 ("BUY valid",{},dict(position=0),200,["GET","POST"]),
 ("SELL valid",{"action":"SELL"},dict(position=50),200,["GET","POST"]),
 ("SELL insufficient",{"action":"SELL"},dict(position=0),200,["GET"]),
 ("position query rejected",{},dict(position_status=500),502,["GET"]),
 ("submission error",{},dict(submit_status=500),502,["GET","POST"]),
 ("quantity cap",{"size":51},{},400,[]),
 ("duplicate",{"duplicate_signal":lambda *a:True},{},200,[]),
 ("master disabled",{"TRADING_ENABLED":"NO"},{},200,[]),
 ("LIVE disabled",{"LIVE_TRADING_ENABLED":"NO"},{},200,[]),
 ("session closed",{"live_market_session_now":lambda:False},{},200,[]),
 ("auth failed",{"get_valid_access_token":lambda:(None,"mock")},{},401,[]),
 ("short position",{},dict(position=-50),409,["GET"]),
 ("existing 50 shares",{},dict(position=50),200,["GET","POST"]),
]
for label,kw,httpkw,status,methods in cases:
    results=[]
    for path in ([old,new] if old else [new]):
        http=MockHTTP(**httpkw);e=env(path,http,**kw);out=e["webhook"]("MOCK")
        assert out[1]==status,(label,path,out)
        assert [c[0] for c in http.calls]==methods,(label,path,http.calls)
        if path==new and methods:
            assert len(http.sessions)==1
            assert all(c[2]["owner"] is http.sessions[0] for c in http.calls)
            assert http.sessions[0].closed
        if path==new:
            resp=Response(out[0],out[1])
            assert e["log_webhook_response_time"](resp) is resp
        results.append(out)
    if old: assert results[0]==results[1],(label,results)
    print("PASS:",label)
print(f"{len(cases)} cases passed; no network or broker calls made.")
