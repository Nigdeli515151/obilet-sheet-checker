const endpoint="https://obilet-sheet-checker.onrender.com";

export async function remoteJourneys(from,to,date) {
  const url=new URL(process.env.ACTIONS_ID_TOKEN_REQUEST_URL);
  url.searchParams.set("audience",endpoint);
  const auth=await fetch(url,{
    headers:{authorization:"Bearer "+process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN},
    redirect:"error",signal:AbortSignal.timeout(15000)
  });
  if(!auth.ok) throw new Error("Render yetkilendirmesi başarısız.");
  const token=(await auth.json()).value;
  if(!token) throw new Error("GitHub kimliği eksik.");
  const response=await fetch(endpoint+"/scan",{
    method:"POST",redirect:"error",signal:AbortSignal.timeout(300000),
    headers:{authorization:"Bearer "+token,"Content-Type":"application/json"},
    body:JSON.stringify({from:String(from),to:String(to),date})
  });
  const body=await response.json().catch(()=>({}));
  if(!response.ok) {
    const source=body.source==="obilet"?"Obilet":"Render";
    const reason=body.code==='WEB_PERMISSION_REQUIRED'?'Render yapilandirmasi: Obilet web veri kullanim izni gerekli.':
      body.code==='API_NOT_CONFIGURED'?'Render yapilandirmasi: Obilet API entegrasyonu henuz hazir degil.':source+" HTTP "+response.status;
    throw Object.assign(new Error(reason),{
      status:response.status,waitUntil:body.waitUntil,code:body.code
    });
  }
  if(!Array.isArray(body.journeys)) throw new Error("Render yanıtı geçersiz.");
  return body.journeys;
}
