package com.nnviet.payment.common.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** Serves //wallets and /wallets/ like /wallets; Spring alone answers 404. */
@Component
public class SlashFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        chain.doFilter(new HttpServletRequestWrapper(request) {
            @Override
            public String getRequestURI() {
                return withoutExtraSlashes(super.getRequestURI());
            }

            @Override
            public String getServletPath() {
                return withoutExtraSlashes(super.getServletPath());
            }
        }, response);
    }

    private static String withoutExtraSlashes(String path) {
        return path.replaceAll("/{2,}", "/").replaceAll("(?<=.)/$", "");
    }
}
