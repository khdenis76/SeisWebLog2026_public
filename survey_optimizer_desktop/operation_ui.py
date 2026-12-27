"""Interactive operation time panel; chart and exact tabular times."""
from .qt import QtWidgets as W,QtGui,Qt
from .operation_time import for_scope,categories

class OperationPanel(W.QWidget):
    def __init__(self,mode,parent=None):
        super().__init__(parent);self.mode=mode;self.scenario=None;self.config=None;self.index=0;self.name='';self.pending=False
        from matplotlib.figure import Figure
        from matplotlib.backends.backend_qtagg import FigureCanvasQTAgg
        l=W.QVBoxLayout(self);l.setContentsMargins(10,9,10,6);l.setSpacing(8)
        row=W.QHBoxLayout()
        row.addWidget(W.QLabel('Time scope'))
        self.scope=W.QComboBox()
        for n,k in [('Selected vessel','selected'),('Critical vessel (fleet EOJ)','critical'),('All active vessels (vessel-hours)','fleet')]:self.scope.addItem(n,k)
        self.scope.setToolTip('Selected vessel: its elapsed calendar time. Critical vessel: longest elapsed schedule, which determines fleet EOJ. All active vessels: sum of vessel-hours, including overlapping work.');self.scope.setToolTipDuration(30000)
        self.scope.currentIndexChanged.connect(self.update_chart);row.addWidget(self.scope,1)
        row.addWidget(W.QLabel('Chart'))
        self.chart=W.QComboBox();self.chart.addItem('Horizontal bars','bar');self.chart.addItem('Donut','donut')
        self.chart.setToolTip('Horizontal bars compare absolute operation hours; donut compares percentages of the selected time scope. Zero-duration categories remain in the table.');self.chart.currentIndexChanged.connect(self.update_chart);row.addWidget(self.chart);l.addLayout(row)
        self.summary=W.QLabel('Calculate a plan to view operation time.');self.summary.setObjectName('info');self.summary.setWordWrap(True);l.addWidget(self.summary)
        self.figure=Figure(facecolor='#f8fafc',layout='constrained');self.canvas=FigureCanvasQTAgg(self.figure);self.canvas.setMinimumHeight(175);l.addWidget(self.canvas,3)
        self.table=W.QTableWidget(0,4);self.table.setHorizontalHeaderLabels(['Operation','Hours','Days','Share (%)']);self.table.verticalHeader().hide()
        self.table.setAlternatingRowColors(True);self.table.setEditTriggers(W.QAbstractItemView.NoEditTriggers)
        self.table.horizontalHeader().setSectionResizeMode(0,W.QHeaderView.Stretch)
        for i in (1,2,3):self.table.horizontalHeader().setSectionResizeMode(i,W.QHeaderView.ResizeToContents)
        self.table.verticalHeader().setMinimumSectionSize(19);self.table.verticalHeader().setDefaultSectionSize(22)
        self.table.setMinimumHeight(204 if mode=='receiver' else 224);self.table.setMaximumHeight(280);l.addWidget(self.table,2)
        self.note=W.QLabel('');self.note.setWordWrap(True);self.note.setObjectName('muted');l.addWidget(self.note)
        self._display([],0)
    def clear(self):
        self.scenario=None;self.config=None;self.table.setRowCount(0)
        self.summary.setText('Calculate a plan to view operation time.');self.note.clear();self._display([],0)
    def set_plan(self,scenario,config,index,name):
        self.scenario=scenario;self.config=config;self.index=index;self.name=name
        # Matplotlib updates are deferred while the map is active.
        self.pending=True
        if self.isVisible():self.update_chart()
    def showEvent(self,event):
        super().showEvent(event)
        if self.pending:self.update_chart()
    def update_chart(self,*_):
        if self.scenario is None:return
        self.pending=False
        try:
            name,vals,fleet=for_scope(self.mode,self.scenario,self.config,self.scope.currentData(),self.index)
            cats=categories(self.mode,self.config)
            rows=[(title,vals[k]/3600,color,meaning) for k,title,color,meaning in cats]
            total=sum(r[1] for r in rows)
            self.summary.setText(f'{self.name} · {name}  |  {total:,.2f} '+('vessel-hours' if fleet else 'h')+f'  ({total/24:,.2f} '+('vessel-days)' if fleet else 'days)'))
            self.note.setText(('Sum across scheduled vessels; overlapping work is counted per vessel. This is NOT fleet elapsed time. ' if fleet else 'Elapsed schedule: parallel activities are counted only once. ')+('Dive/ascent are not separate events in this solver; basket servicing occurs only when capacity is exhausted and more work is required.' if self.mode=='receiver' else 'Weather and technical allowances are estimated calendar shares; efficiency loss is separate.'))
            self._display(rows,total)
        except Exception as exc:
            self.table.setRowCount(0);self.summary.setText(str(exc));self._display([],0)
    def _display(self,rows,total):
        self.figure.clear()
        donut=self.chart.currentData()=='donut' and any(r[1]>0 for r in rows)
        if donut:
            ax,legax=self.figure.subplots(1,2,gridspec_kw={'width_ratios':[1,1.25]});legax.axis('off')
        else:ax=self.figure.add_subplot(111)
        ax.set_facecolor('#f8fafc')
        self.table.setRowCount(len(rows)+1 if rows else 0)
        for i,(title,h,color,meaning) in enumerate(rows):
            a=W.QTableWidgetItem(title);swatch=QtGui.QPixmap(12,12);swatch.fill(QtGui.QColor(color));a.setIcon(QtGui.QIcon(swatch));a.setToolTip(meaning);self.table.setItem(i,0,a)
            for j,value in enumerate((h,h/24,100*h/total if total else 0),1):
                item=W.QTableWidgetItem(f'{value:,.2f}');item.setTextAlignment(Qt.AlignRight|Qt.AlignVCenter);item.setToolTip(meaning);self.table.setItem(i,j,item)
        if rows:
            for j,v in enumerate(('TOTAL',f'{total:,.2f}',f'{total/24:,.2f}',f'{100 if total else 0:.2f}')):
                a=W.QTableWidgetItem(v);font=a.font();font.setBold(True);a.setFont(font)
                if j:a.setTextAlignment(Qt.AlignRight|Qt.AlignVCenter)
                self.table.setItem(len(rows),j,a)
        plot=[r for r in rows if r[1]>0]
        if not plot:
            ax.axis('off');ax.text(.5,.5,'No operation time to display',ha='center',va='center',color='#657789',transform=ax.transAxes)
        elif self.chart.currentData()=='donut':
            sizes=[r[1] for r in plot];colors=[r[2] for r in plot]
            wedges,_=ax.pie(sizes,colors=colors,startangle=90,counterclock=False,
                            wedgeprops=dict(width=.35,edgecolor='white',linewidth=1.4))
            ax.text(0,.15,f'{total:,.1f}',ha='center',va='center',fontsize=17,fontweight='bold',color='#20374c')
            ax.text(0,-.20,'vessel-hours' if self.scope.currentData()=='fleet' else 'hours',ha='center',va='center',color='#637587',fontsize=8.5)
            legax.legend(wedges,[f'{r[0]}  {r[1]:.2f} h ({100*r[1]/total:.1f}%)' for r in plot],
                         loc='center left',frameon=False,fontsize=9)
        else:
            names=[r[0] for r in plot];hours=[r[1] for r in plot];colors=[r[2] for r in plot]
            ax.barh(range(len(hours)),hours,height=.61,color=colors)
            ax.set_yticks(range(len(hours)),names,fontsize=9);ax.invert_yaxis()
            maxh=max(hours);ax.set_xlim(0,maxh*1.32)
            for y,h in enumerate(hours):
                ax.text(h+maxh*.018,y,f'{h:,.2f} h  ({100*h/total:.1f}%)',va='center',fontsize=9,color='#263b4e')
            ax.set_xlabel('Combined vessel-hours' if self.scope.currentData()=='fleet' else 'Elapsed hours',color='#637587')
            ax.grid(axis='x',color='#dce5ee',linewidth=.7);ax.set_axisbelow(True)
            for spine in ('top','right','left'):ax.spines[spine].set_visible(False)
            ax.tick_params(axis='y',length=0);ax.tick_params(axis='x',colors='#657789')
        self.canvas.draw_idle()
