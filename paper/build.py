"""Render the same Markdown manuscript to acmart LaTeX and a fallback PDF.
PDF uses ReportLab because a TeX installation may not be available. For an
actual ACM-formatted submission compile paper.tex with acmart and pdflatex.
"""
import re
from pathlib import Path
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import BaseDocTemplate, PageTemplate, Frame, Paragraph, Spacer, Image, Table, TableStyle, NextPageTemplate, FrameBreak
P=Path(__file__).resolve().parent
lines=(P/'manuscript.md').read_text().splitlines()

def blocks():
 i=0
 while i<len(lines):
  s=lines[i].strip()
  if not s: i+=1; continue
  if s.startswith('|'):
   rows=[]
   while i<len(lines) and lines[i].startswith('|'):
    cells=[x.strip() for x in lines[i].strip().strip('|').split('|')]
    if not all(re.fullmatch(r'[-: ]+',x) for x in cells): rows.append(cells)
    i+=1
   yield 'table',rows;continue
  if s.startswith('!['):
   m=re.match(r'!\[(.*)\]\((.*)\)',s);yield 'image',(m.group(1),m.group(2));i+=1;continue
  if s.startswith('# '): yield 'title',s[2:];i+=1;continue
  if s.startswith('## '): yield 'heading',s[3:];i+=1;continue
  text=[]
  while i<len(lines) and lines[i].strip() and not lines[i].startswith(('#','|','![')):
   text.append(lines[i].strip());i+=1
  yield 'paragraph',' '.join(text)

def tex(s):
 return ''.join({'\\':r'\textbackslash{}','&':r'\&','%':r'\%','$':r'\$','#':r'\#','_':r'\_','{':r'\{','}':r'\}','~':r'\textasciitilde{}','^':r'\textasciicircum{}','–':'--','—':'---'}.get(c,c) for c in s)
bs=list(blocks()); out=[r'\documentclass[sigconf,anonymous,review]{acmart}',r'\settopmatter{printacmref=false}',r'\usepackage{graphicx}',r'\usepackage{booktabs}',r'\begin{document}',r'\title{'+tex(bs[0][1])+'}',r'\author{Anonymous}',r'\begin{abstract}']
# Abstract must appear before maketitle under acmart.
abstract=next(v for i,(k,v) in enumerate(bs) if i>0 and bs[i-1]==('heading','Abstract') and k=='paragraph')
out += [tex(abstract),r'\end{abstract}',r'\maketitle']
skip=False
for kind,val in bs[1:]:
 if kind=='heading' and val=='Abstract': skip=True;continue
 if skip and kind=='paragraph': skip=False;continue
 if kind=='paragraph' and val.startswith('Anonymous submission'):continue
 if kind=='heading': out.append(r'\section{'+tex(re.sub(r'^\d+\.\s*','',val))+'}')
 elif kind=='paragraph':out.append(tex(val)+'\n')
 elif kind=='image':
  caption,name=val;out.extend([r'\begin{figure}[t]',r'\centering',r'\includegraphics[width=\columnwidth]{'+name.replace('.png','.pdf')+'}',r'\caption{'+tex(caption)+'}',r'\end{figure}'])
 elif kind=='table':
  out.extend([r'\begin{table}[t]',r'\centering',r'\caption{Median wall time in seconds.}',r'\scriptsize',r'\begin{tabular}{lrrrrr}',r'\toprule'])
  for j,row in enumerate(val):
   out.append(' & '.join(tex(x) for x in row)+r' \\');
   if j==0:out.append(r'\midrule')
  out.extend([r'\bottomrule',r'\end{tabular}',r'\end{table}'])
out.append(r'\end{document}');(P/'paper.tex').write_text('\n'.join(out)+'\n')

W,H=612,792; margin=42; gap=17; col=(W-2*margin-gap)/2
styles={
 'title':ParagraphStyle('title',fontName='Times-Bold',fontSize=17,leading=20,alignment=TA_CENTER,spaceAfter=9),
 'heading':ParagraphStyle('heading',fontName='Times-Bold',fontSize=10,leading=12,spaceBefore=7,spaceAfter=4),
 'body':ParagraphStyle('body',fontName='Times-Roman',fontSize=9,leading=11,spaceAfter=5),
 'caption':ParagraphStyle('caption',fontName='Times-Italic',fontSize=8,leading=9,spaceAfter=5),
 'small':ParagraphStyle('small',fontName='Times-Roman',fontSize=7,leading=8),
}
doc=BaseDocTemplate(str(P/'paper.pdf'),pagesize=(W,H),leftMargin=margin,rightMargin=margin,topMargin=margin,bottomMargin=margin)
full=Frame(margin,H-margin-85,W-2*margin,85,id='title',showBoundary=0,leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
left=Frame(margin,margin,col,H-2*margin-90,id='leftfirst',leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
right=Frame(margin+col+gap,margin,col,H-2*margin-90,id='rightfirst',leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
a=Frame(margin,margin,col,H-2*margin,id='left',leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
b=Frame(margin+col+gap,margin,col,H-2*margin,id='right',leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)
def footer(c,d):
 c.setFont('Times-Roman',8);c.drawCentredString(W/2,25,str(d.page))
doc.addPageTemplates([PageTemplate(id='first',frames=[full,left,right],onPage=footer),PageTemplate(id='later',frames=[a,b],onPage=footer)])
story=[Paragraph(escape(bs[0][1]),styles['title']),Paragraph('Anonymous submission — preliminary research draft',styles['caption']),NextPageTemplate('later'),FrameBreak()]
for kind,val in bs[1:]:
 if kind=='paragraph':
  if val.startswith('Anonymous submission'):continue
  story.append(Paragraph(escape(val),styles['body']))
 elif kind=='heading':story.append(Paragraph(escape(val),styles['heading']))
 elif kind=='image':
  caption,name=val; story.append(Image(str(P/name),width=col,height=col*(3.1/6.4 if 'latency' in name else 2.6/6.4)));story.append(Paragraph(escape(caption),styles['caption']))
 elif kind=='table':
  data=[[Paragraph(escape(c),styles['small']) for c in row] for row in val]
  t=Table(data,colWidths=[col*.14,col*.19,col*.19,col*.16,col*.16,col*.16],repeatRows=1);t.setStyle(TableStyle([('LINEABOVE',(0,0),(-1,0),.5,colors.black),('LINEBELOW',(0,0),(-1,0),.5,colors.black),('LINEBELOW',(0,-1),(-1,-1),.5,colors.black),('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),2),('RIGHTPADDING',(0,0),(-1,-1),2)]));story.extend([t,Spacer(1,5)])
doc.build(story)
print('Wrote',P/'paper.tex','and',P/'paper.pdf')
