use std::collections::VecDeque;

use crate::kernel::error::KernelError;
use crate::kernel::runtime::context::PipelineRunContext;

/// In-process breadth-first dispatch queue for cascaded pipeline contexts.
pub struct DispatchQueue {
    queue: VecDeque<PipelineRunContext>,
    recursion_limit: usize,
}

impl DispatchQueue {
    pub fn new(recursion_limit: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            recursion_limit,
        }
    }

    pub fn push(&mut self, context: PipelineRunContext) -> Result<(), KernelError> {
        if context.depth > self.recursion_limit {
            return Err(KernelError::RecursionLimit {
                limit: self.recursion_limit,
            });
        }
        self.queue.push_back(context);
        Ok(())
    }

    pub fn pop(&mut self) -> Option<PipelineRunContext> {
        self.queue.pop_front()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }
}
