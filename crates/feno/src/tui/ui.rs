use crate::{
    format::{format_duration_ms, kv_cache_hit_pct},
    tui::state::{FocusPane, InFlightTurn, ModalState, RunFilter, TextInput, ToastLevel, TuiApp},
};
use feno_protocol::{ApprovalItem, ContentBlock, Role, RunMode, RunStreamEvent, RunSummary};
use ratatui::{
    Frame,
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Block, Borders, Cell, Clear, List, ListItem, Paragraph, Row, Scrollbar,
        ScrollbarOrientation, ScrollbarState, Table, TableState,
    },
};

/// Renders the entire `feno tui` dashboard and any active modal overlay into `frame`.
pub fn render(frame: &mut Frame, app: &mut TuiApp) {
    let area = frame.area();
    if area.width == 0 || area.height == 0 {
        return;
    }

    let top_rows = if area.height >= 8 { 2 } else { 1 };
    let footer_rows = if area.height >= 10 {
        if app.toast.is_some() { 2 } else { 1 }
    } else {
        1
    };

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(top_rows),
            Constraint::Min(1),
            Constraint::Length(footer_rows),
        ])
        .split(area);

    render_top_bar(frame, chunks[0], app);
    render_main_panes(frame, chunks[1], app);
    render_footer(frame, chunks[2], app);

    if let Some(modal) = app.modal.clone() {
        render_modal(frame, area, app, &modal);
    }
}

fn render_top_bar(frame: &mut Frame, area: Rect, app: &TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let online = app.is_online();
    let badge_span = if online {
        Span::styled(
            " ● ONLINE ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Green)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            " ● OFFLINE ",
            Style::default()
                .fg(Color::White)
                .bg(Color::Red)
                .add_modifier(Modifier::BOLD),
        )
    };

    let mut line1_spans = vec![
        badge_span,
        Span::raw(" "),
        Span::styled(
            truncate_chars(&app.endpoint_label, 34),
            Style::default().fg(Color::Cyan),
        ),
    ];

    if let Some(h) = app.health.as_ref() {
        let wal_span = if h.wal_ok {
            Span::styled(
                "WAL:OK",
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::styled(
                "WAL:DEGRADED",
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            )
        };

        line1_spans.extend([
            Span::styled(" │ ", Style::default().fg(Color::DarkGray)),
            Span::raw(format!("up {}", format_duration_ms(h.uptime_ms))),
            Span::styled(" │ ", Style::default().fg(Color::DarkGray)),
            wal_span,
            Span::styled(" │ ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!(
                    "Primary: {}  Ephemeral: {}",
                    h.active_primary_crofts, h.active_ephemeral_crofts
                ),
                Style::default().fg(Color::White),
            ),
            Span::styled(" │ ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("Running: {}", h.running_runs),
                Style::default().fg(Color::Cyan),
            ),
        ]);
    } else {
        line1_spans.extend([
            Span::styled(" │ ", Style::default().fg(Color::DarkGray)),
            Span::styled("waiting for fenod...", Style::default().fg(Color::Yellow)),
        ]);
    }

    line1_spans.extend([
        Span::styled(" │ ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            format!("KV: {:.1}%", app.aggregate_kv_hit_pct()),
            Style::default()
                .fg(Color::Magenta)
                .add_modifier(Modifier::BOLD),
        ),
    ]);

    let mut lines = vec![Line::from(line1_spans)];

    if area.height >= 2 {
        let mut tab_spans = Vec::new();
        let has_pending_approvals = !app.pending_approvals.is_empty();

        for filter in RunFilter::ALL_TABS {
            let count = app.count_for_filter(filter);
            let is_active = app.run_filter == filter;
            let text = format!(" [{}:{} ({})] ", filter.key_digit(), filter.label(), count);

            let style = if is_active {
                if filter == RunFilter::WaitingApproval && (has_pending_approvals || count > 0) {
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Yellow)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Cyan)
                        .add_modifier(Modifier::BOLD)
                }
            } else if filter == RunFilter::WaitingApproval && (has_pending_approvals || count > 0) {
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::Gray)
            };

            tab_spans.push(Span::styled(text, style));
            tab_spans.push(Span::raw(" "));
        }

        let agent_badge = match app.agent_filter.as_deref() {
            Some(agent) => format!("[A:Agent={agent}]"),
            None => "[A:All Agents]".to_string(),
        };
        tab_spans.push(Span::styled(
            agent_badge,
            Style::default().fg(Color::LightBlue),
        ));

        if let Some(err) = app.connection_error.as_deref() {
            tab_spans.push(Span::raw("  "));
            tab_spans.push(Span::styled(
                format!("⚠ {}", truncate_chars(err, 52)),
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            ));
        }

        lines.push(Line::from(tab_spans));
    }

    frame.render_widget(Paragraph::new(lines), area);
}

fn render_main_panes(frame: &mut Frame, area: Rect, app: &mut TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let panes = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(38), Constraint::Percentage(62)])
        .split(area);

    render_left_pane(frame, panes[0], app);
    render_right_pane(frame, panes[1], app);
}

fn render_left_pane(frame: &mut Frame, area: Rect, app: &TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let show_approvals_split = !app.pending_approvals.is_empty() && area.height >= 10;
    let (runs_area, approvals_area) = if show_approvals_split {
        let queue_rows = ((app.pending_approvals.len() as u16) + 2)
            .clamp(5, 8)
            .min(area.height / 2);
        let split = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(5), Constraint::Length(queue_rows)])
            .split(area);
        (split[0], Some(split[1]))
    } else {
        (area, None)
    };

    render_runs_table(frame, runs_area, app);

    if let Some(appr_rect) = approvals_area {
        render_approvals_queue(frame, appr_rect, app);
    }
}

fn render_runs_table(frame: &mut Frame, area: Rect, app: &TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let focused = app.focus == FocusPane::RunsList;
    let border_style = if focused {
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(Color::DarkGray)
    };

    let filtered = app.filtered_runs();
    let title = format!(" Runs ({}/{}) ", filtered.len(), app.runs.len());
    let block = Block::bordered().title(title).border_style(border_style);

    if filtered.is_empty() {
        let empty_msg = if app.runs.is_empty() {
            "No runs yet.\nPress [t] to trigger a run."
        } else {
            "No runs match active filter.\nPress [1] to view all runs."
        };
        let p = Paragraph::new(empty_msg)
            .style(Style::default().fg(Color::DarkGray))
            .alignment(Alignment::Center)
            .block(block);
        frame.render_widget(p, area);
        return;
    }

    let header = Row::new([
        Cell::from("STATE"),
        Cell::from("MD"),
        Cell::from("AGENT"),
        Cell::from("STP"),
        Cell::from("KV%"),
        Cell::from("GOAL"),
    ])
    .style(
        Style::default()
            .fg(Color::Gray)
            .add_modifier(Modifier::BOLD | Modifier::UNDERLINED),
    );

    let rows: Vec<Row> = filtered
        .iter()
        .map(|run| build_run_table_row(run))
        .collect();

    let widths = [
        Constraint::Length(9),
        Constraint::Length(2),
        Constraint::Length(12),
        Constraint::Length(3),
        Constraint::Length(6),
        Constraint::Min(8),
    ];

    let table = Table::new(rows, widths)
        .header(header)
        .block(block)
        .column_spacing(1)
        .highlight_symbol("▶ ")
        .row_highlight_style(
            Style::default()
                .bg(Color::Rgb(36, 48, 68))
                .add_modifier(Modifier::BOLD),
        );

    let mut table_state = TableState::default().with_selected(app.selected_visible_index());
    frame.render_stateful_widget(table, area, &mut table_state);
}

fn build_run_table_row(run: &RunSummary) -> Row<'static> {
    let (badge, badge_style) = state_badge_and_style(&run.state);
    let (mode_short, mode_style) = mode_badge_and_style(&run.mode);
    let kv_pct = kv_cache_hit_pct(run.prompt_tokens, run.cached_tokens);
    let goal = truncate_chars(&single_line(&run.goal_summary), 48);

    Row::new([
        Cell::from(Span::styled(badge.to_string(), badge_style)),
        Cell::from(Span::styled(mode_short.to_string(), mode_style)),
        Cell::from(truncate_chars(&run.agent_id, 12)),
        Cell::from(format!("{:>3}", run.step_count)),
        Cell::from(format!("{kv_pct:>5.1}%")),
        Cell::from(goal),
    ])
}

fn render_approvals_queue(frame: &mut Frame, area: Rect, app: &TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let title = format!(
        " ! Pending Approvals ({}) [a:Approve / d:Deny] ",
        app.pending_approvals.len()
    );
    let block = Block::bordered().title(title).border_style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );

    let items: Vec<ListItem> = app
        .pending_approvals
        .iter()
        .map(|appr| {
            let agent = appr
                .agent_id
                .as_deref()
                .or_else(|| {
                    app.runs
                        .iter()
                        .find(|r| r.id == appr.run_id)
                        .map(|r| r.agent_id.as_str())
                })
                .unwrap_or("-");
            let is_selected_run = app.selected_run_id.as_deref() == Some(appr.run_id.as_str());
            let marker = if is_selected_run { "★ " } else { "• " };

            ListItem::new(Line::from(vec![
                Span::styled(marker, Style::default().fg(Color::Yellow)),
                Span::styled(
                    appr.tool_name.clone(),
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(format!(" ({agent}) "), Style::default().fg(Color::Cyan)),
                Span::raw(truncate_chars(&single_line(&appr.risk_summary), 36)),
            ]))
        })
        .collect();

    frame.render_widget(List::new(items).block(block), area);
}

fn render_right_pane(frame: &mut Frame, area: Rect, app: &mut TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let focused = app.focus == FocusPane::StreamInspector;
    let border_style = if focused {
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(Color::DarkGray)
    };

    let follow_tag = if app.follow_tail {
        "[FOLLOW]"
    } else {
        "[PAUSED]"
    };

    let title = match app.selected_run_id.as_deref() {
        Some(id) => format!(" Inspector: {id} {follow_tag} "),
        None => format!(" Inspector {follow_tag} "),
    };

    let outer_block = Block::bordered().title(title).border_style(border_style);
    let inner = outer_block.inner(area);
    frame.render_widget(outer_block, area);

    if inner.width == 0 || inner.height == 0 {
        return;
    }

    let Some(run) = app.selected_run().cloned() else {
        let placeholder = Paragraph::new(
            "No run selected.\nPress [t] to trigger a new run or [1-4] to change filters.",
        )
        .style(Style::default().fg(Color::DarkGray))
        .alignment(Alignment::Center);
        frame.render_widget(placeholder, inner);
        return;
    };

    let selected_approvals: Vec<ApprovalItem> = app
        .pending_approvals_for_run(&run.id)
        .into_iter()
        .cloned()
        .collect();

    let meta_height = if inner.height >= 6 { 3 } else { 1 };
    let approval_card_height = if let Some(first_appr) = selected_approvals.first()
        && inner.height >= 11
    {
        let diff_lines = first_appr
            .diff_preview
            .as_deref()
            .map(|d| d.lines().count().min(8) as u16)
            .unwrap_or(0);
        let desired = 6 + diff_lines;
        let max_allowed = (inner.height.saturating_sub(meta_height + 4)).max(5);
        desired.min(max_allowed)
    } else {
        0
    };

    let right_chunks = if approval_card_height > 0 {
        Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(meta_height),
                Constraint::Length(approval_card_height),
                Constraint::Min(1),
            ])
            .split(inner)
    } else {
        Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(meta_height), Constraint::Min(1)])
            .split(inner)
    };

    render_run_metadata_banner(frame, right_chunks[0], &run, app);

    let stream_area = if approval_card_height > 0 {
        if let Some(first_appr) = selected_approvals.first() {
            render_approval_card(
                frame,
                right_chunks[1],
                first_appr,
                selected_approvals.len(),
            );
        }
        right_chunks[2]
    } else {
        right_chunks[1]
    };

    render_stream_events(frame, stream_area, app);
}

fn render_run_metadata_banner(frame: &mut Frame, area: Rect, run: &RunSummary, app: &TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let (state_label, state_style) = state_badge_and_style(&run.state);
    let follow_span = if app.follow_tail {
        Span::styled(
            "[FOLLOW]",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            "[PAUSED]",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        )
    };

    let kv_pct = if let Some(detail) = app.selected_run_detail.as_ref()
        && detail.run.id == run.id
        && detail.cache_hit_ratio > 0.0
    {
        if detail.cache_hit_ratio > 1.0 {
            detail.cache_hit_ratio.clamp(0.0, 100.0)
        } else {
            (detail.cache_hit_ratio * 100.0).clamp(0.0, 100.0)
        }
    } else {
        kv_cache_hit_pct(run.prompt_tokens, run.cached_tokens)
    };

    let line1 = Line::from(vec![
        Span::styled("run: ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            run.id.clone(),
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  "),
        Span::styled("agent: ", Style::default().fg(Color::DarkGray)),
        Span::styled(run.agent_id.clone(), Style::default().fg(Color::Cyan)),
        Span::raw("  "),
        Span::styled("mode: ", Style::default().fg(Color::DarkGray)),
        Span::raw(run.mode.clone()),
        Span::raw("  "),
        Span::styled("state: ", Style::default().fg(Color::DarkGray)),
        Span::styled(state_label.to_string(), state_style),
        Span::raw("  "),
        follow_span,
    ]);

    let mut lines = vec![line1];

    if area.height >= 2 {
        let mut line2_spans = Vec::new();
        if let Some(branch) = run.worktree_branch.as_deref() {
            line2_spans.push(Span::styled(
                "branch: ",
                Style::default().fg(Color::DarkGray),
            ));
            line2_spans.push(Span::styled(
                branch.to_string(),
                Style::default().fg(Color::LightGreen),
            ));
            if let Some(sha) = run.worktree_head_sha.as_deref() {
                line2_spans.push(Span::styled(
                    format!(" @ {}", truncate_chars(sha, 10)),
                    Style::default().fg(Color::DarkGray),
                ));
            }
            line2_spans.push(Span::raw("  "));
        }
        line2_spans.push(Span::styled("goal: ", Style::default().fg(Color::DarkGray)));
        line2_spans.push(Span::raw(truncate_chars(
            &single_line(&run.goal_summary),
            (area.width as usize).saturating_sub(14).max(12),
        )));
        lines.push(Line::from(line2_spans));
    }

    if area.height >= 3 {
        let line3 = Line::from(vec![
            Span::styled("tokens: ", Style::default().fg(Color::DarkGray)),
            Span::raw(format!(
                "in {} / cached {} (",
                run.prompt_tokens, run.cached_tokens
            )),
            Span::styled(
                format!("{kv_pct:.1}% KV-hit"),
                Style::default()
                    .fg(Color::Magenta)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(format!(
                ") / out {}   steps: {}",
                run.completion_tokens, run.step_count
            )),
        ]);
        lines.push(line3);
    }

    frame.render_widget(Paragraph::new(lines), area);
}

fn render_approval_card(frame: &mut Frame, area: Rect, approval: &ApprovalItem, total_count: usize) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let extra = if total_count > 1 {
        format!(" (+{} more)", total_count - 1)
    } else {
        String::new()
    };
    let title = format!(" ⚠ APPROVAL REQUIRED: {}{} ", approval.id, extra);
    let block = Block::bordered().title(title).border_style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.width == 0 || inner.height == 0 {
        return;
    }

    let args_str = serde_json::to_string(&approval.tool_args).unwrap_or_else(|_| "{}".to_string());
    let max_cols = (inner.width as usize).max(12);

    let mut lines = vec![
        Line::from(vec![
            Span::styled("tool: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                approval.tool_name.clone(),
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!(" (call={}, step=#{})  ", approval.tool_use_id, approval.step_seq),
                Style::default().fg(Color::Gray),
            ),
            Span::styled(
                "[a] Approve",
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw("   "),
            Span::styled(
                "[d] Deny",
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(vec![
            Span::styled("risk: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                truncate_chars(&single_line(&approval.risk_summary), max_cols.saturating_sub(6)),
                Style::default().fg(Color::White),
            ),
        ]),
        Line::from(vec![
            Span::styled("args: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                truncate_chars(&single_line(&args_str), max_cols.saturating_sub(6)),
                Style::default().fg(Color::Cyan),
            ),
        ]),
    ];

    if let Some(diff) = approval.diff_preview.as_deref()
        && !diff.trim().is_empty()
    {
        for raw_line in diff.lines().take(12) {
            let style = if raw_line.starts_with("@@") {
                Style::default().fg(Color::Cyan)
            } else if raw_line.starts_with('+') {
                Style::default().fg(Color::Green)
            } else if raw_line.starts_with('-') {
                Style::default().fg(Color::Red)
            } else {
                Style::default().fg(Color::Gray)
            };
            lines.push(Line::from(Span::styled(
                truncate_chars(raw_line, max_cols),
                style,
            )));
        }
    }

    frame.render_widget(Paragraph::new(lines), inner);
}

fn render_stream_events(frame: &mut Frame, area: Rect, app: &mut TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let block = Block::default()
        .borders(Borders::TOP)
        .border_style(Style::default().fg(Color::DarkGray))
        .title(" Live Event Stream ");
    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.width == 0 || inner.height == 0 {
        return;
    }

    let wrap_width = (inner.width as usize).saturating_sub(1).max(10);
    let in_flight = app
        .in_flight_turn
        .as_ref()
        .filter(|t| app.selected_run_id.as_deref() == Some(t.run_id.as_str()));
    let lines = build_stream_lines(&app.stream_events, in_flight, wrap_width);

    if lines.is_empty() {
        app.sync_viewport_metrics(0, inner.height as usize);
        let waiting = Paragraph::new("Waiting for SSE run events...")
            .style(Style::default().fg(Color::DarkGray));
        frame.render_widget(waiting, inner);
        return;
    }

    let total_lines = lines.len();
    app.sync_viewport_metrics(total_lines, inner.height as usize);

    let scroll_y = app.scroll_offset.min(u16::MAX as usize) as u16;
    let paragraph = Paragraph::new(lines).scroll((scroll_y, 0));
    frame.render_widget(paragraph, inner);

    if total_lines > inner.height as usize && inner.width >= 4 {
        let mut scrollbar_state =
            ScrollbarState::new(app.max_scroll().saturating_add(1)).position(app.scroll_offset);
        frame.render_stateful_widget(
            Scrollbar::new(ScrollbarOrientation::VerticalRight),
            inner,
            &mut scrollbar_state,
        );
    }
}

fn build_stream_lines(
    events: &[RunStreamEvent],
    in_flight: Option<&InFlightTurn>,
    width: usize,
) -> Vec<Line<'static>> {
    let mut out = Vec::new();

    for ev in events {
        match ev {
            RunStreamEvent::StepCommitted {
                step,
                prompt_tokens,
                cached_tokens,
                completion_tokens,
            } => {
                let role_label = match step.turn.role {
                    Role::User => "user",
                    Role::Assistant => "assistant",
                };
                let mut meta = Vec::new();
                if let Some(model) = step.model_id.as_deref() {
                    meta.push(model.to_string());
                }
                if let Some(ms) = step.duration_ms {
                    meta.push(format!("{ms}ms"));
                }
                if *prompt_tokens > 0 || *cached_tokens > 0 || *completion_tokens > 0 {
                    let pct = kv_cache_hit_pct(*prompt_tokens, *cached_tokens);
                    meta.push(format!("{pct:.1}% KV-hit"));
                }
                let meta_suffix = if meta.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", meta.join(", "))
                };

                out.push(Line::from(vec![
                    Span::styled(
                        format!("#{} {} ({})", step.seq, step.kind, role_label),
                        Style::default()
                            .fg(Color::White)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(meta_suffix, Style::default().fg(Color::DarkGray)),
                ]));

                for block in &step.turn.blocks {
                    match block {
                        ContentBlock::Reasoning { text, .. } => {
                            let reason_style = Style::default()
                                .fg(Color::DarkGray)
                                .add_modifier(Modifier::ITALIC);
                            push_wrapped_prefixed(
                                &mut out,
                                "  [reasoning] ",
                                "    ",
                                text,
                                reason_style,
                                width,
                            );
                        }
                        ContentBlock::Text { text } => {
                            if text.trim_start().starts_with("[USER STEERING]") {
                                let steer_style = Style::default()
                                    .fg(Color::LightMagenta)
                                    .add_modifier(Modifier::BOLD);
                                push_wrapped_prefixed(
                                    &mut out,
                                    "  ",
                                    "    ",
                                    text.trim(),
                                    steer_style,
                                    width,
                                );
                            } else {
                                push_wrapped_prefixed(
                                    &mut out,
                                    "  ",
                                    "  ",
                                    text,
                                    Style::default().fg(Color::Gray),
                                    width,
                                );
                            }
                        }
                        ContentBlock::ToolUse { id, name, input } => {
                            let args = serde_json::to_string(input)
                                .unwrap_or_else(|_| "{}".to_string());
                            let summary = format!("{name}({id}) {args}");
                            push_wrapped_prefixed(
                                &mut out,
                                "  [tool_call] ",
                                "    ",
                                &summary,
                                Style::default().fg(Color::Cyan),
                                width,
                            );
                        }
                        ContentBlock::ToolResult {
                            tool_use_id,
                            content,
                            is_error,
                        } => {
                            let (status_label, hdr_style, body_style) = if *is_error {
                                (
                                    "ERROR",
                                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                                    Style::default().fg(Color::LightRed),
                                )
                            } else {
                                (
                                    "ok",
                                    Style::default().fg(Color::Green),
                                    Style::default().fg(Color::Gray),
                                )
                            };
                            out.push(Line::from(Span::styled(
                                format!("  [tool_result] {tool_use_id} ({status_label})"),
                                hdr_style,
                            )));
                            if !content.trim().is_empty() {
                                let preview = truncate_stream_block(content, 24);
                                push_wrapped_prefixed(
                                    &mut out,
                                    "    ",
                                    "    ",
                                    &preview,
                                    body_style,
                                    width,
                                );
                            }
                        }
                    }
                }
            }
            RunStreamEvent::SteeringQueued {
                steering_id,
                author,
                message,
                ..
            } => {
                let text = format!("({author}, {steering_id}): {message}");
                push_wrapped_prefixed(
                    &mut out,
                    "⚡ [steering queued] ",
                    "  ",
                    &text,
                    Style::default()
                        .fg(Color::Magenta)
                        .add_modifier(Modifier::BOLD),
                    width,
                );
            }
            RunStreamEvent::ModelDelta { .. } => {}
            RunStreamEvent::ApprovalRequested { approval } => {
                let text = format!(
                    "{} — {} ({})",
                    approval.id, approval.tool_name, approval.risk_summary
                );
                push_wrapped_prefixed(
                    &mut out,
                    "⚠ [approval requested] ",
                    "  ",
                    &text,
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                    width,
                );
            }
            RunStreamEvent::StateChanged { run_id, state, .. } => {
                let (_, st_style) = state_badge_and_style(state);
                out.push(Line::from(vec![
                    Span::styled(
                        format!("──▶ [state] {run_id} -> "),
                        Style::default()
                            .fg(Color::White)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(state.clone(), st_style.add_modifier(Modifier::BOLD)),
                ]));
            }
        }
    }

    if let Some(turn) = in_flight {
        out.push(Line::from(vec![
            Span::styled(
                format!("┌─ [step #{}] ", turn.step_seq),
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                "STREAMING... ▍",
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
        ]));

        if !turn.reasoning.is_empty() {
            let reason_style = Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::ITALIC);
            push_wrapped_prefixed(
                &mut out,
                "│ [reasoning] ",
                "│   ",
                &turn.reasoning,
                reason_style,
                width,
            );
        }

        if !turn.text.is_empty() {
            let live_text = format!("{}▍", turn.text);
            push_wrapped_prefixed(
                &mut out,
                "│ ",
                "│ ",
                &live_text,
                Style::default().fg(Color::Cyan),
                width,
            );
        }

        if !turn.tool_calls.is_empty() {
            let mut spans = vec![
                Span::styled("│ ", Style::default().fg(Color::Cyan)),
                Span::styled(
                    "[tool_call] ",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
            ];
            for (idx, tool_name) in turn.tool_calls.iter().enumerate() {
                if idx > 0 {
                    spans.push(Span::raw(" "));
                }
                spans.push(Span::styled(
                    format!(" {tool_name} "),
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ));
            }
            out.push(Line::from(spans));
        }

        out.push(Line::from(Span::styled(
            "└────────────────────────────",
            Style::default().fg(Color::Cyan),
        )));
    }

    out
}

fn push_wrapped_prefixed(
    out: &mut Vec<Line<'static>>,
    first_prefix: &str,
    cont_prefix: &str,
    raw_text: &str,
    style: Style,
    width: usize,
) {
    let mut is_first_line = true;
    for logical_line in raw_text.lines() {
        let prefix = if is_first_line {
            first_prefix
        } else {
            cont_prefix
        };
        is_first_line = false;

        let chars: Vec<char> = logical_line.chars().collect();
        if chars.is_empty() {
            out.push(Line::from(Span::styled(prefix.to_string(), style)));
            continue;
        }

        let mut start = 0;
        let mut first_chunk = true;
        while start < chars.len() {
            let pfx = if first_chunk { prefix } else { cont_prefix };
            let chunk_avail = width.saturating_sub(pfx.chars().count()).max(4);
            let end = (start + chunk_avail).min(chars.len());
            let slice: String = chars[start..end].iter().collect();
            out.push(Line::from(Span::styled(format!("{pfx}{slice}"), style)));
            start = end;
            first_chunk = false;
        }
    }
}

fn truncate_stream_block(content: &str, max_lines: usize) -> String {
    let all_lines: Vec<&str> = content.lines().collect();
    if all_lines.len() <= max_lines {
        return content.to_string();
    }
    let mut kept: Vec<String> = all_lines[..max_lines]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    kept.push(format!(
        "... [{} more lines truncated]",
        all_lines.len() - max_lines
    ));
    kept.join("\n")
}

fn render_footer(frame: &mut Frame, area: Rect, app: &TuiApp) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    let mut lines = Vec::new();

    if area.height >= 2
        && let Some(toast) = app.toast.as_ref()
    {
        let (prefix, style) = match toast.level {
            ToastLevel::Info => (
                "✓ ",
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ),
            ToastLevel::Error => (
                "✗ ",
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            ),
        };
        lines.push(Line::from(vec![
            Span::styled(prefix, style),
            Span::styled(
                truncate_chars(&toast.text, (area.width as usize).saturating_sub(3)),
                style,
            ),
        ]));
    }

    let hotkeys = Line::from(vec![
        hotkey_span("Tab"),
        Span::raw(" Pane "),
        hotkey_span("1-4"),
        Span::raw(" Filter "),
        hotkey_span("j/k"),
        Span::raw(" Nav "),
        hotkey_span("f"),
        Span::raw(" Follow "),
        hotkey_span("t"),
        Span::raw(" Trigger "),
        hotkey_span("s"),
        Span::raw(" Steer "),
        hotkey_span("a"),
        Span::raw(" Approve "),
        hotkey_span("d"),
        Span::raw(" Deny "),
        hotkey_span("c"),
        Span::raw(" Cancel "),
        hotkey_span("r"),
        Span::raw(" Refresh "),
        hotkey_span("?"),
        Span::raw(" Help "),
        hotkey_span("q"),
        Span::raw(" Quit"),
    ]);

    if lines.is_empty()
        && area.height == 1
        && let Some(toast) = app.toast.as_ref()
        && toast.level == ToastLevel::Error
    {
        lines.push(Line::from(Span::styled(
            format!("✗ {}", truncate_chars(&toast.text, area.width as usize)),
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        )));
    } else {
        lines.push(hotkeys);
    }

    frame.render_widget(Paragraph::new(lines), area);
}

fn render_modal(frame: &mut Frame, area: Rect, app: &TuiApp, modal: &ModalState) {
    let (desired_w, desired_h) = match modal {
        ModalState::Steer { .. } => (68, 9),
        ModalState::Trigger { .. } => (72, 13),
        ModalState::Approve { .. } => (70, 11),
        ModalState::Deny { .. } => (70, 11),
        ModalState::CancelConfirm { .. } => (60, 9),
        ModalState::Help => (74, 21),
    };

    let popup = centered_rect(desired_w, desired_h, area);
    if popup.width < 6 || popup.height < 4 {
        return;
    }

    frame.render_widget(Clear, popup);

    match modal {
        ModalState::Steer { run_id, input } => {
            let block = Block::bordered()
                .title(format!(" Steer Run: {run_id} "))
                .border_style(
                    Style::default()
                        .fg(Color::Magenta)
                        .add_modifier(Modifier::BOLD),
                );
            let inner = block.inner(popup);
            frame.render_widget(block, popup);

            let lines = vec![
                Line::from(Span::styled(
                    "Queue mid-run steering instruction (injected on next user turn):",
                    Style::default().fg(Color::Gray),
                )),
                Line::from(""),
                render_input_line("> ", input, true),
                Line::from(""),
                modal_hint_line(&[("Enter", "Submit"), ("Ctrl+u", "Clear"), ("Esc", "Cancel")]),
            ];
            frame.render_widget(Paragraph::new(lines), inner);
        }
        ModalState::Trigger {
            agent_input,
            custom_agent_edit,
            mode,
            prompt_input,
            ..
        } => {
            let block = Block::bordered()
                .title(" Trigger New Agent Run ")
                .border_style(
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                );
            let inner = block.inner(popup);
            frame.render_widget(block, popup);

            let mode_span = match mode {
                RunMode::Readonly => Span::styled(
                    " readonly (ephemeral :ro) ",
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                RunMode::Mutating => Span::styled(
                    " mutating (primary :rw) ",
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
            };

            let agent_hint = if *custom_agent_edit {
                " [editing custom ID | Ctrl+e: prompt]"
            } else if app.known_agents.len() > 1 {
                " [↑/↓ cycle | Ctrl+e: custom]"
            } else {
                " [Ctrl+e: edit agent]"
            };

            let agent_line = if *custom_agent_edit {
                render_input_line("Agent:  ", agent_input, true)
            } else {
                Line::from(vec![
                    Span::styled("Agent:  ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        agent_input.as_str().to_string(),
                        Style::default()
                            .fg(Color::Cyan)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(agent_hint, Style::default().fg(Color::DarkGray)),
                ])
            };

            let lines = vec![
                agent_line,
                Line::from(vec![
                    Span::styled("Mode:   ", Style::default().fg(Color::DarkGray)),
                    mode_span,
                    Span::styled(
                        "  [Tab / Ctrl+t to toggle]",
                        Style::default().fg(Color::DarkGray),
                    ),
                ]),
                Line::from(""),
                Line::from(Span::styled(
                    "Prompt / Goal:",
                    Style::default().fg(Color::Gray),
                )),
                render_input_line("> ", prompt_input, !*custom_agent_edit),
                Line::from(""),
                modal_hint_line(&[
                    ("Enter", "Trigger"),
                    ("Tab", "Toggle Mode"),
                    ("Ctrl+e", "Edit Agent"),
                    ("Esc", "Cancel"),
                ]),
            ];
            frame.render_widget(Paragraph::new(lines), inner);
        }
        ModalState::Approve {
            approval,
            note_input,
        } => {
            let block = Block::bordered()
                .title(format!(" Approve Tool Execution: {} ", approval.id))
                .border_style(
                    Style::default()
                        .fg(Color::Green)
                        .add_modifier(Modifier::BOLD),
                );
            let inner = block.inner(popup);
            frame.render_widget(block, popup);

            let lines = vec![
                Line::from(vec![
                    Span::styled("Tool: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        approval.tool_name.clone(),
                        Style::default()
                            .fg(Color::Yellow)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!("  (run {})", approval.run_id),
                        Style::default().fg(Color::Gray),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Risk: ", Style::default().fg(Color::DarkGray)),
                    Span::raw(truncate_chars(
                        &single_line(&approval.risk_summary),
                        (inner.width as usize).saturating_sub(7),
                    )),
                ]),
                Line::from(""),
                Line::from(Span::styled(
                    "Optional audit note:",
                    Style::default().fg(Color::Gray),
                )),
                render_input_line("> ", note_input, true),
                Line::from(""),
                modal_hint_line(&[("Enter", "Approve"), ("Esc", "Cancel")]),
            ];
            frame.render_widget(Paragraph::new(lines), inner);
        }
        ModalState::Deny {
            approval,
            note_input,
        } => {
            let block = Block::bordered()
                .title(format!(" Deny Tool Execution: {} ", approval.id))
                .border_style(Style::default().fg(Color::Red).add_modifier(Modifier::BOLD));
            let inner = block.inner(popup);
            frame.render_widget(block, popup);

            let mut lines = vec![
                Line::from(vec![
                    Span::styled("Tool: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        approval.tool_name.clone(),
                        Style::default()
                            .fg(Color::Yellow)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!("  (run {})", approval.run_id),
                        Style::default().fg(Color::Gray),
                    ),
                ]),
                Line::from(Span::styled(
                    "Required reason note (fed back to the agent):",
                    Style::default().fg(Color::LightRed),
                )),
                render_input_line("> ", note_input, true),
            ];

            if let Some(toast) = app.toast.as_ref()
                && toast.level == ToastLevel::Error
            {
                lines.push(Line::from(Span::styled(
                    format!("⚠ {}", toast.text),
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                )));
            } else {
                lines.push(Line::from(""));
            }

            lines.push(modal_hint_line(&[("Enter", "Deny"), ("Esc", "Cancel")]));
            frame.render_widget(Paragraph::new(lines), inner);
        }
        ModalState::CancelConfirm {
            run_id,
            agent_id,
            state,
        } => {
            let block = Block::bordered()
                .title(" Confirm Run Cancellation ")
                .border_style(Style::default().fg(Color::Red).add_modifier(Modifier::BOLD));
            let inner = block.inner(popup);
            frame.render_widget(block, popup);

            let lines = vec![
                Line::from(vec![
                    Span::raw("Cancel active run "),
                    Span::styled(
                        run_id.clone(),
                        Style::default()
                            .fg(Color::White)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::raw("?"),
                ]),
                Line::from(Span::styled(
                    format!("Agent: {agent_id}   Current state: {state}"),
                    Style::default().fg(Color::Gray),
                )),
                Line::from(""),
                modal_hint_line(&[("y / Enter", "Confirm Cancel"), ("n / Esc", "Keep Running")]),
            ];
            frame.render_widget(Paragraph::new(lines), inner);
        }
        ModalState::Help => {
            let block = Block::bordered()
                .title(" feno tui — Keyboard Shortcuts ")
                .border_style(
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                );
            let inner = block.inner(popup);
            frame.render_widget(block, popup);

            let help_rows = [
                ("Tab / Shift+Tab / h / l", "Switch focus between Runs & Stream"),
                ("1 / 2 / 3 / 4", "Filter: All / Active / Approvals / Done"),
                ("A", "Cycle discovered agent filter"),
                ("j / k / ↑ / ↓", "Select run (left) or scroll stream (right)"),
                ("PgUp / PgDn", "Jump 15 rows / lines"),
                ("g / G (Home / End)", "Jump to top / bottom (G resumes follow)"),
                ("f", "Toggle live stream tail [FOLLOW] / [PAUSED]"),
                ("t", "Trigger a new readonly or mutating run"),
                ("s", "Queue mid-run steering instruction"),
                ("a", "Approve pending tool call (+ optional note)"),
                ("d", "Deny pending tool call (requires reason note)"),
                ("c", "Cancel active run (with confirmation)"),
                ("r", "Force immediate daemon state refresh"),
                ("?", "Toggle this help overlay"),
                ("q / Ctrl+c", "Quit feno tui"),
            ];

            let mut lines: Vec<Line> = help_rows
                .iter()
                .map(|(keys, desc)| {
                    Line::from(vec![
                        Span::styled(
                            format!("  {keys:<24}"),
                            Style::default()
                                .fg(Color::Cyan)
                                .add_modifier(Modifier::BOLD),
                        ),
                        Span::raw(*desc),
                    ])
                })
                .collect();

            lines.push(Line::from(""));
            lines.push(modal_hint_line(&[("? / Esc / Enter", "Close Help")]));
            frame.render_widget(Paragraph::new(lines), inner);
        }
    }
}

fn render_input_line(prefix: &str, input: &TextInput, active: bool) -> Line<'static> {
    let prefix_span = Span::styled(
        prefix.to_string(),
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    );

    if !active {
        return Line::from(vec![prefix_span, Span::raw(input.as_str().to_string())]);
    }

    let (before, cursor_ch, after) = input.split_for_cursor();
    let cursor_str = cursor_ch
        .map(|c| c.to_string())
        .unwrap_or_else(|| " ".to_string());

    Line::from(vec![
        prefix_span,
        Span::raw(before.to_string()),
        Span::styled(
            cursor_str,
            Style::default()
                .fg(Color::Black)
                .bg(Color::White)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(after.to_string()),
    ])
}

fn modal_hint_line(pairs: &[(&str, &str)]) -> Line<'static> {
    let mut spans = Vec::new();
    for (idx, (key, label)) in pairs.iter().enumerate() {
        if idx > 0 {
            spans.push(Span::raw("   "));
        }
        spans.push(hotkey_span(key));
        spans.push(Span::raw(format!(" {label}")));
    }
    Line::from(spans)
}

fn hotkey_span(key: &str) -> Span<'static> {
    Span::styled(
        format!("[{key}]"),
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    )
}

fn state_badge_and_style(state: &str) -> (&'static str, Style) {
    match state {
        "RUNNING" => (
            "RUNNING",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        "WAITING_APPROVAL" => (
            "!APPROVAL",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        "QUEUED" => ("QUEUED", Style::default().fg(Color::Blue)),
        "SLEEPING" => ("SLEEPING", Style::default().fg(Color::Magenta)),
        "COMPLETED" => ("COMPLETED", Style::default().fg(Color::Green)),
        "FAILED" => (
            "FAILED",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
        "CANCELLED" => ("CANCELLED", Style::default().fg(Color::DarkGray)),
        _ => ("UNKNOWN", Style::default().fg(Color::Gray)),
    }
}

fn mode_badge_and_style(mode: &str) -> (&'static str, Style) {
    match mode {
        "mutating" => (
            "RW",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        _ => ("RO", Style::default().fg(Color::Gray)),
    }
}

fn centered_rect(max_width: u16, max_height: u16, area: Rect) -> Rect {
    let width = max_width.min(area.width.saturating_sub(2)).max(1).min(area.width);
    let height = max_height
        .min(area.height.saturating_sub(2))
        .max(1)
        .min(area.height);
    let x = area.x + area.width.saturating_sub(width) / 2;
    let y = area.y + area.height.saturating_sub(height) / 2;
    Rect::new(x, y, width, height)
}

fn single_line(s: &str) -> String {
    s.replace(['\r', '\n'], " ")
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    if max_chars <= 3 {
        return s.chars().take(max_chars).collect();
    }
    let prefix: String = s.chars().take(max_chars - 3).collect();
    format!("{prefix}...")
}
