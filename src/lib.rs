#![no_std]

pub mod ring_buffer;
pub mod triple_buffer;

#[cfg(test)]
#[global_allocator]
static ALLOC: assert_no_alloc::AllocDisabler = assert_no_alloc::AllocDisabler;
