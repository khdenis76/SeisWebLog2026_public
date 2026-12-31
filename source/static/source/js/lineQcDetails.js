// Source QC detail tab renderers. Text is assigned through textContent, never HTML.
export function renderShotTable(host, payload, filters, onChange) {
    host.replaceChildren();
    const el = (name, cls, text) => {
        const node = document.createElement(name);
        if (cls) node.className = cls;
        if (text !== undefined) node.textContent = text;
        return node;
    };
    const button = (label, action, disabled = false) => {
        const b = el("button", "btn btn-outline-secondary btn-sm", label);
        b.type = "button"; b.disabled = disabled; b.addEventListener("click", action);
        return b;
    };
    const selector = (label, options, value) => {
        const wrap = el("label", "swl-line-field");
        wrap.append(el("span", "small text-muted", label));
        const select = el("select", "form-select form-select-sm");
        options.forEach(([key, title]) => select.append(new Option(title, key)));
        select.value = value;
        wrap.append(select);
        return [wrap, select];
    };
    const toolbar = el("div", "swl-line-detail-toolbar");
    const searchForm = el("form", "swl-line-detail-form");
    const searchLabel = el("label", "swl-line-field swl-line-search");
    searchLabel.append(el("span", "small text-muted", "Search SPS records"));
    const search = el("input", "form-control form-control-sm");
    search.type = "search"; search.maxLength = 120;
    search.placeholder = "SP, time, coordinates, code…"; search.value = filters.q || "";
    searchLabel.append(search);
    const [codeLabel, code] = selector("Point code", [["","All codes"],
        ...payload.codes.map(c => [c.code || "__blank__", `${c.code || "(blank)"} (${c.count})`])], filters.point_code || "");
    const filter = el("button", "btn btn-primary btn-sm", "Filter");
    filter.type = "submit";
    searchForm.append(searchLabel, codeLabel, filter,
        button("Clear", () => onChange({q:"",point_code:"",page:1})));
    searchForm.addEventListener("submit", ev => {
        ev.preventDefault(); onChange({q:search.value.trim(),point_code:code.value,page:1});
    });
    const sortForm = el("form","swl-line-detail-form");
    const [sortLabel, sort] = selector("Sort by", payload.columns.map(c => [c.key,c.label]), payload.sort);
    const [dirLabel, dir] = selector("Order", [["asc","Ascending"],["desc","Descending"]],payload.dir);
    const sortButton = el("button","btn btn-outline-primary btn-sm","Sort");
    sortButton.type = "submit";
    sortForm.append(sortLabel,dirLabel,sortButton);
    sortForm.addEventListener("submit",ev=>{
        ev.preventDefault(); onChange({sort:sort.value,dir:dir.value,page:1});
    });
    toolbar.append(searchForm,sortForm);
    host.append(toolbar);
    const count = el("div","swl-line-detail-count small text-muted");
    count.textContent = `${payload.count.toLocaleString()} filtered / ${payload.total.toLocaleString()} records`;
    host.append(count);
    const scroll = el("div","swl-line-details-scroll");
    scroll.tabIndex = 0;
    scroll.setAttribute("aria-label","SPS shot records");
    const table = el("table","swl-line-details-table");
    const thead = el("thead");
    const header = el("tr");
    for (const col of payload.columns) {
        const th = el("th");
        th.scope = "col";
        if (payload.sort === col.key) th.setAttribute("aria-sort",payload.dir === "asc" ? "ascending" : "descending");
        const b = el("button","swl-line-sort-header",col.label + (payload.sort === col.key ? payload.dir === "asc" ? " ▲" : " ▼" : ""));
        b.type = "button";
        b.addEventListener("click", () => onChange({sort:col.key,dir:payload.sort === col.key && payload.dir === "asc" ? "desc" : "asc",page:1}));
        th.append(b); header.append(th);
    }
    thead.append(header); table.append(thead);
    const tbody = el("tbody");
    for (const row of payload.rows) {
        const tr = el("tr");
        payload.columns.forEach((col,i) => {
            const value = row.values[i];
            let shown = value == null || value === "" ? "—" :
                typeof value === "number" && col.decimals != null ? value.toFixed(col.decimals) : String(value);
            const td = el("td",col.kind === "number" ? "swl-line-num" : "",shown);
            if (col.key === "PointCode" || col.key === "FireCode") {
                td.style.color = row.color; td.style.fontWeight = "700";
            }
            tr.append(td);
        });
        tbody.append(tr);
    }
    if (!payload.rows.length) {
        const tr = el("tr"), td = el("td","text-muted p-3","No matching SPS records.");
        td.colSpan = payload.columns.length; tr.append(td); tbody.append(tr);
    }
    table.append(tbody); scroll.append(table); host.append(scroll);
    const footer = el("div","swl-line-detail-toolbar swl-line-pagination");
    const from = payload.count ? (payload.page-1)*payload.page_size+1 : 0;
    const to = Math.min(payload.count,payload.page*payload.page_size);
    footer.append(el("span","small text-muted",`${from.toLocaleString()}–${to.toLocaleString()} of ${payload.count.toLocaleString()} · Page ${payload.page}/${payload.pages}`),
        button("First",()=>onChange({page:1}),payload.page===1),
        button("Previous",()=>onChange({page:payload.page-1}),payload.page===1),
        button("Next",()=>onChange({page:payload.page+1}),payload.page===payload.pages),
        button("Last",()=>onChange({page:payload.pages}),payload.page===payload.pages));
    host.append(footer);
}

export function renderLineStatistics(host, payload) {
    host.replaceChildren();
    const el = (name, cls, text) => {
        const node = document.createElement(name);
        if (cls) node.className = cls;
        if (text !== undefined) node.textContent = text;
        return node;
    };
    const fmt = (value,decimals=2) => value==null ? "—" : Number(value).toLocaleString(undefined,{minimumFractionDigits:decimals,maximumFractionDigits:decimals});
    const n = v => fmt(v,0);
    const duration = v => {
        if (v==null) return "—";
        const total = Math.round(v);
        const h = Math.floor(total/3600), m = Math.floor(total%3600/60), s = total%60;
        return `${String(h).padStart(2,"0")}:${String(m).padStart(2,"0")}:${String(s).padStart(2,"0")}`;
    };
    const cards = el("div","swl-line-stat-cards");
    for (const [label,value,cls] of [
        ["SPS records",n(payload.total),""],["Unique shot points",n(payload.unique_points),""],
        ["Sail lines / attempts",n(payload.sail_count),""],["Production",n(payload.production),"kpi-production"],
        ["Non-production",n(payload.nonprod),"kpi-nonprod"],["Kill",n(payload.kill),"kpi-kill"],
        ["Other / unclassified",n(payload.other),""],["Invalid timestamps",n(payload.invalid_time),""]]) {
        const card = el("div","swl-source-kpi "+cls);
        card.append(el("span","",label),el("strong","",value));cards.append(card);
    }
    host.append(cards);
    function section(title) {
        const wrap = el("section","swl-line-stat-section");
        wrap.append(el("h3","",title));host.append(wrap);return wrap;
    }
    function table(wrap,headers,rows) {
        const scroller=el("div","swl-line-details-scroll swl-line-stat-scroll");
        const table=el("table","swl-line-details-table");
        const head=el("thead"), hrow=el("tr");
        headers.forEach(h=>{const th=el("th","",h);th.scope="col";hrow.append(th);});
        head.append(hrow);table.append(head);
        const body=el("tbody");
        rows.forEach(row=>{
            const tr=el("tr");
            row.forEach(value=>{
                const td=el("td","",typeof value==="object" && value!==null ? value.text : value==null ? "—" : String(value));
                if(typeof value==="object" && value!==null && value.color){td.style.color=value.color;td.style.fontWeight="700";}
                tr.append(td);
            });body.append(tr);
        });
        if(!rows.length){const tr=el("tr"),td=el("td","text-muted","No data");td.colSpan=headers.length;tr.append(td);body.append(tr);}
        table.append(body);scroller.append(table);wrap.append(scroller);
    }
    let group=section("Line timing (UTC)");
    table(group,["Period","Start","End","Elapsed (hh:mm:ss)"],[
        ["All shots",payload.start,payload.end,duration(payload.elapsed)],
        ["Production shots",payload.prod_start,payload.prod_end,duration(payload.prod_duration)],
        ["Sum of sail-line spans","—","—",duration(payload.sail_duration_sum)]]);
    group.append(el("p","small text-muted mb-0",payload.note));
    group=section("Measurement statistics");
    table(group,["Parameter","Unit","N","Min","Max","Avg","SD","Within QC"],payload.metrics.map(m=>[
        m.label,m.unit,n(m.n),fmt(m.min,m.decimals),fmt(m.max,m.decimals),fmt(m.avg,m.decimals),fmt(m.std,m.decimals),m.in_spec==null?"—":fmt(m.in_spec,1)+"%"]));
    group.append(el("p","small text-muted mb-0",payload.tide),el("p","small text-muted mb-0",payload.offset));
    group=section("Point code distribution");
    table(group,["Point code","Records","% of records"],payload.codes.map(c=>[
        {text:c.code||"(blank)",color:c.color},n(c.count),payload.total?fmt(c.count/payload.total*100,1)+"%":"—"]));
    group.append(el("p","small text-muted mb-0",payload.classification));
    group=section("Sail-line breakdown");
    table(group,["Sail line","FSP","LSP","Records","Production","Non-prod.","Kill","Other","Start UTC","End UTC","Elapsed","Prod. start","Prod. end","Prod. span"],payload.sails.map(s=>[
        s.sail,s.fsp,s.lsp,n(s.rows),n(s.production),n(s.nonprod),n(s.kill),n(s.other),s.start,s.end,duration(s.elapsed),s.prod_start,s.prod_end,duration(s.prod_duration)]));
}
