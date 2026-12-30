import fs from 'node:fs/promises';
import {Workbook, SpreadsheetFile} from '@oai/artifact-tool';
const [input,output]=process.argv.slice(2);
const data=JSON.parse(await fs.readFile(input,'utf8'));
const wb=Workbook.create({defaultFont:'Arial'});
const d=wb.worksheets.add('Dashboard');
const tabs={Zones:'zones',Daily:'revenue_daily',Reconciliation:'reconciliation',Quality:'quality',Gate:'gate'};
const dark='#233B50', light='#336B87', pale='#EAF2F6';
function setup(s,title,endCol='K',rows=45){
  s.showGridLines=false;
  s.getRange(`A1:${endCol}${rows}`).format.font={name:'Arial',size:10,color:'#1F2937'};
  s.getRange('A:A').format.columnWidth=2.83;
  s.getRange(`B2:${endCol}2`).format.borders={bottom:{style:'thin',color:light}};
  s.getRange('B2').values=[[title]];s.getRange('B2').format.font={name:'Arial',size:14,bold:true,color:dark};
  s.getRange('B3').values=[[s.name]];
}
function header(s,r){s.getRange(r).format.fill=dark;s.getRange(r).format.font={name:'Arial',size:10,bold:true,color:'#FFFFFF'};s.getRange(r).format.horizontalAlignment='center';}
let lens={};
for(const [name,key] of Object.entries(tabs)){
 const s=wb.worksheets.add(name), v=data[key];
 const n=v.length, c=v[0].length, last=String.fromCharCode(65+c);lens[name]=n+4;
 setup(s, name==='Zones'?'Published trip and revenue aggregates':name==='Daily'?'Daily revenue from published mart':name==='Reconciliation'?'Refined payment reconciliation':name==='Quality'?'Processing-run quality scorecard':'Latest critical quality checks',last,n+5);
 s.getRangeByIndexes(4,1,n,c).values=v;
 const used=s.getRange(`B5:${last}${n+4}`);used.format.rowHeight=14;used.format.autofitColumns();
 header(s,`B5:${last}5`);s.freezePanes.freezeRows(5);
 for(let i=0;i<c;i++){let l=String.fromCharCode(66+i);s.getRange(`${l}:${l}`).format.columnWidth=Math.max(14,Math.min(35,Math.max(...v.map(r=>String(r[i]??'').length))+4));}
 if(name==='Gate'){s.getRange(`C6:D${n+4}`).setNumberFormat('0.000');s.getRange(`E6:E${n+4}`).conditionalFormats.addCustom('=E6="FAIL"',{fill:'#FEE2E2',font:{color:'#B91C1C',bold:true}});}
 if(name==='Zones')s.getRange(`J6:K${n+4}`).setNumberFormat('#,##0.00');
 if(name==='Daily')s.getRange(`C6:D${n+4}`).setNumberFormat('#,##0.00');
 if(name==='Reconciliation')s.getRange(`D6:E${n+4}`).setNumberFormat('#,##0.00');
 s.getRange('B4').values=[['Source: dashboard_data/'+key+'.csv (local synthetic run)']];
}
setup(d,'CityPulse mobility analytics','L',39);
d.getRange('B:B').format.columnWidth=27;d.getRange('C:C').format.columnWidth=19;d.getRange('D:D').format.columnWidth=18;d.getRange('E:L').format.columnWidth=12;
d.getRange('B5').values=[['Synthetic data, local DuckDB; not live GCP']];
d.getRange('B6').values=[['Revenue publication']];d.getRange('C6').values=[[data.publication_status]];d.getRange('C6').format.fill='#DDF3E6';d.getRange('C6').format.font.bold=true;
d.getRange('B7').values=[['Choose service zone']];d.getRange('C7').values=[['ALL']];d.getRange('C7').format.fill='#FFF2B5';d.getRange('C7').dataValidation={rule:{type:'list',values:['ALL',...data.zones.slice(1).map(r=>r[0])]}};
header(d,'B9:C9');d.getRange('B9:C9').values=[['Selected zone KPI','Value']];
const z=lens.Zones, sum=(col)=>`IF($C$7="ALL",SUM(Zones!${col}6:${col}${z}),SUMIF(Zones!$B$6:$B$${z},$C$7,Zones!${col}6:${col}${z}))`;
const metrics=[['Published trips',`=${sum('C')}`],['Completed trips',`=${sum('D')}`],['Cancelled trips',`=${sum('E')}`],['Cancellation rate','=IFERROR(C12/C10,"n.a.")'],['Avg pickup wait (min)',`=IFERROR(${sum('F')}/${sum('G')}/60,"n.a.")`],['Avg trip duration (min)',`=IFERROR(${sum('H')}/${sum('I')}/60,"n.a.")`],['Expected fare (currency units)',`=${sum('J')}`],['Net revenue (currency units)',`=${sum('K')}`]];
for(let i=0;i<metrics.length;i++){d.getRange(`B${10+i}`).values=[[metrics[i][0]]];d.getRange(`C${10+i}`).formulas=[[metrics[i][1]]];}
d.getRange('C10:C12').setNumberFormat('#,##0');d.getRange('C13').setNumberFormat('0.0%');d.getRange('C14:C15').setNumberFormat('0.0');d.getRange('C16:C17').setNumberFormat('#,##0.00');d.getRange('B17:C17').format.fill=pale;d.getRange('B17:C17').format.font.bold=true;
d.getRange('B19:D19').values=[['Service zone','Trips','Net revenue']];header(d,'B19:D19');
for(let i=0;i<data.zones.length-1;i++){d.getRange(`B${20+i}:D${20+i}`).formulas=[[`=Zones!B${6+i}`,`=Zones!C${6+i}`,`=Zones!K${6+i}`]];}
d.getRange(`C20:C${18+data.zones.length}`).setNumberFormat('#,##0');d.getRange(`D20:D${18+data.zones.length}`).setNumberFormat('#,##0.00');
const chart=d.charts.add('bar',d.getRange(`B19:C${18+data.zones.length}`));chart.title='Published trips by service zone';chart.hasLegend=false;chart.series.items[0].fill=light;chart.titleTextStyle.fontSize=12;chart.titleTextStyle.typeface='Arial';chart.setPosition('E9','L24');chart.apply({xAxis:{majorGridlines:null},yAxis:{min:0,numberFormatCode:'#,##0',numberFormatSourceLinked:false}});
const daily=d.charts.add('line',{});daily.title='Daily net revenue (currency units)';daily.hasLegend=false;daily.titleTextStyle.fontSize=12;daily.titleTextStyle.typeface='Arial';const ser=daily.series.add('Net revenue');ser.categoryFormula=`'Daily'!$B$6:$B$${lens.Daily}`;ser.formula=`'Daily'!$D$6:$D$${lens.Daily}`;ser.line={fill:light,style:'solid',width:2};daily.setPosition('E25','L39');daily.apply({xAxis:{majorGridlines:null},yAxis:{min:0,numberFormatCode:'#,##0',numberFormatSourceLinked:false}});
d.getRange('B28:C28').values=[['Data quality (all zones)','Value']];header(d,'B28:C28');
const q=lens.Quality;
for(const [i,label,col] of [[29,'Received','C'],[30,'Accepted','D'],[31,'Rejected','E'],[32,'Duplicate messages','F'],[33,'Late records','G'],[34,'Unaccounted','H']]){d.getRange(`B${i}`).values=[[label]];d.getRange(`C${i}`).formulas=[[`=SUM(Quality!${col}6:${col}${q})`]];}
d.getRange('C29:C34').setNumberFormat('#,##0');d.getRange('B35').values=[['Critical checks failed']];d.getRange('C35').formulas=[[`=COUNTIF(Gate!E6:E${lens.Gate},"FAIL")`]];d.getRange('C35').conditionalFormats.add('cellIs',{operator:'greaterThan',formula:0,format:{fill:'#FEE2E2'}});
d.getRange('B37').values=[['Zone selection updates KPI rows 10–17.']];d.getRange('B38').values=[['Charts and quality reflect all zones. Dec 15 is a partial completion day.']];
d.getRange('B39').values=[['Refresh: replace source tab rows from export CSVs.']];
d.getRange('B10:B39').format.rowHeight=15; d.getRange('C7').values=[['AIRPORT']]; wb.recalculate(); console.log('AIRPORT check',d.getRange('C10').values,d.getRange('C17').values); d.getRange('C7').values=[['ALL']];
wb.recalculate();console.log((await wb.inspect({kind:'region',sheetId:'Dashboard',range:'B9:C17',maxChars:4000,tableMaxRows:12,tableMaxCols:2})).ndjson);
const preview=await wb.render({sheetName:'Dashboard',range:'A1:L39',scale:1,format:'png'});await fs.writeFile(output+'.png',new Uint8Array(await preview.arrayBuffer()));
const xlsx=await SpreadsheetFile.exportXlsx(wb);await xlsx.save(output);
